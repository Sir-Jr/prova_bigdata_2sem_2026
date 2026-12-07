"""Estágio ``rdd``: receita por usuário com a API de baixo nível do Spark (RDD).

Contrato (README, "Spark RDD"):

- entrada: ``events.jsonl``; saída: ``revenue_by_user.csv`` (``user_id,revenue``);
- ``revenue`` = soma de ``price`` dos eventos ``purchase`` de cada usuário,
  com 2 casas; só usuários com ao menos uma compra; ordem por ``user_id``
  crescente (numérica);
- só a API de baixo nível: nada de DataFrame nem de Spark SQL.

Cadeia (transformações são lazy; só a ação ``collect`` executa)::

    textFile ─► map(interpretar_linha) ─► filter(é compra) ─► map((user_id, price))
      ─► reduceByKey(somar_ignorando_nulos) ─► sortByKey(numPartitions=1) ─► collect

O ``reduceByKey`` soma dentro de cada partição antes do shuffle (o combiner do
MapReduce); o ``groupByKey`` mandaria todos os preços pela rede. O
``sortByKey`` padrão não é totalmente lazy: ele amostra os dados para dividir
as faixas de chave, e isso dispara jobs. Com ``numPartitions=1`` não há faixas,
e a cadeia só executa no ``collect`` (o resultado vai inteiro ao driver mesmo).
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from mercadofacil.normalizacao import ValorInvalido, normalizar_inteiro, normalizar_preco
from mercadofacil.saida import escrever_csv, formatar_2casas
from mercadofacil.spark import sessao_spark

if TYPE_CHECKING:
    from pyspark import Accumulator, RDD, SparkContext

NOME_ARQUIVO = "events.jsonl"
CABECALHO = ("user_id", "revenue")
TIPO_COMPRA = "purchase"

log = logging.getLogger("mercadofacil.rdd")


@dataclass
class Contadores:
    """Acumuladores do Spark preenchidos durante a ação (só para o log).

    Um acumulador atualizado dentro de uma transformação pode contar duas vezes
    se uma tarefa for reexecutada; sem falhas (modo local) a contagem é exata.
    Eles não influenciam a receita, só o relatório de dados sujos.
    """

    linhas_invalidas: "Accumulator[int]"
    compras_sem_usuario: "Accumulator[int]"
    compras_sem_preco: "Accumulator[int]"
    precos_invalidos: "Accumulator[int]"


def criar_contadores(sc: "SparkContext") -> Contadores:
    return Contadores(*(sc.accumulator(0) for _ in range(4)))


# Registro interpretado: (é compra, user_id, price). Fora de compra, os dois
# últimos campos não importam.
Registro = tuple[bool, Any, Any]


def interpretar_linha(linha: str, contadores: Contadores | None = None) -> Registro | None:
    """Interpreta uma linha do JSONL, com as regras de dados sujos do projeto.

    - linha vazia: ignorada (não é registro), devolve ``None``;
    - JSON inválido ou que não é objeto: a linha é descartada (``None``);
    - evento que não é ``purchase``: devolve ``(False, None, None)``;
    - compra sem ``user_id`` válido: sem chave, não pode ser atribuída a
      ninguém e é descartada (``None``), como o produto sem chave do ``nosql``;
    - compra com ``price`` nulo ou inválido: o preço vira ``None`` e a compra
      continua (campo inválido vira null, como no ``stream`` e no ``nosql``).
    """
    if not linha.strip():
        return None
    try:
        evento = json.loads(linha)
    except json.JSONDecodeError:
        evento = None
    if not isinstance(evento, dict):
        if contadores:
            contadores.linhas_invalidas.add(1)
        return None
    if evento.get("event_type") != TIPO_COMPRA:
        return (False, None, None)
    try:
        usuario = normalizar_inteiro(evento.get("user_id"), "user_id")
    except ValorInvalido:
        if contadores:
            contadores.compras_sem_usuario.add(1)
        return None
    try:
        preco = normalizar_preco(evento.get("price"))
    except ValorInvalido:
        preco = None
        if contadores:
            contadores.precos_invalidos.add(1)
    else:
        if preco is None and contadores:
            contadores.compras_sem_preco.add(1)
    return (True, usuario, preco)


def somar_ignorando_nulos(a: float | None, b: float | None) -> float | None:
    """Soma com a semântica do ``SUM`` do SQL: ``None`` não soma; só ``None`` dá ``None``.

    É associativa e comutativa, por isso pode rodar antes do shuffle.
    """
    if a is None:
        return b
    if b is None:
        return a
    return a + b


def montar_receita(linhas: "RDD[str]", contadores: Contadores | None = None) -> "RDD":
    """Monta (sem executar) o RDD ``(user_id, receita)`` ordenado por ``user_id``."""
    return (
        linhas.map(lambda linha: interpretar_linha(linha, contadores))
        .filter(lambda registro: registro is not None and registro[0])
        .map(lambda registro: (registro[1], registro[2]))
        .reduceByKey(somar_ignorando_nulos)
        .sortByKey(ascending=True, numPartitions=1)
    )


def localizar_entrada(entrada: Path) -> Path:
    """Aceita o próprio ``events.jsonl`` ou o diretório que o contém."""
    if entrada.is_dir():
        arquivo = entrada / NOME_ARQUIVO
        if not arquivo.is_file():
            raise FileNotFoundError(f"{NOME_ARQUIVO} não encontrado em {entrada}")
        return arquivo
    return entrada


def _linhagem(rdd: "RDD") -> str:
    texto = rdd.toDebugString()
    return texto.decode("utf-8") if isinstance(texto, bytes) else str(texto)


def executar(entrada: Path, saida: Path) -> None:
    """Ponto de entrada do estágio (chamado pela CLI)."""
    arquivo = localizar_entrada(entrada)
    with sessao_spark("rdd") as spark:
        sc = spark.sparkContext
        contadores = criar_contadores(sc)
        receita = montar_receita(sc.textFile(str(arquivo)), contadores)
        log.info("linhagem do RDD (montada, ainda não executada):\n%s", _linhagem(receita))
        resultado = receita.collect()  # a ação: só o resultado agregado vem ao driver
        problemas = {
            "linhas inválidas (descartadas)": contadores.linhas_invalidas.value,
            "compras sem user_id válido (descartadas)": contadores.compras_sem_usuario.value,
            "compras sem price (não somam)": contadores.compras_sem_preco.value,
            "compras com price inválido (viram null, não somam)": (
                contadores.precos_invalidos.value
            ),
        }

    for descricao, quantidade in problemas.items():
        if quantidade:
            log.warning("%d %s", quantidade, descricao)
    # Quem entra é definido pelo contrato ("ao menos uma compra"): um usuário
    # só com compras sem preço entra, com a receita conhecida (0.00), e o log
    # avisa. Excluí-lo esconderia uma compra que existiu.
    sem_receita = [usuario for usuario, total in resultado if total is None]
    if sem_receita:
        log.warning(
            "%d usuários só com compras sem preço aparecem com receita conhecida "
            "0.00: %s", len(sem_receita), sem_receita[:10],
        )
    linhas = [
        (str(usuario), formatar_2casas(0.0 if total is None else total))
        for usuario, total in resultado
    ]
    log.info("%d usuários com compra", len(linhas))
    escrever_csv(saida, CABECALHO, linhas)
