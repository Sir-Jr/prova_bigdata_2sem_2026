"""Estágio ``wordcount``: contagem de palavras no paradigma MapReduce (Hadoop).

Contrato (README, "Hadoop, HDFS e MapReduce"):

- entrada: ``titles.txt`` (um título por linha); saída: ``wordcount.csv``
  com cabeçalho ``word,count``;
- palavra = token de ``str.split()``, sem alterar maiúsculas/minúsculas;
- ordenação: ``count`` decrescente e, em empate, ``word`` crescente.

As etapas do MapReduce ficam explícitas, uma função por etapa, na ordem em
que o Hadoop as executa::

    titles.txt
      │ 1. dividir_em_splits  arquivo  -> splits de linhas inteiras  (InputSplit + RecordReader)
      │ 2. mapear             split    -> [(palavra, 1), ...]         (Mapper: 1 tarefa por split)
      │ 3. combinar           [(p, 1)] -> [(p, soma local), ...]      (Combiner, opcional)
      │ 4. embaralhar         pares    -> [(p, [v1, v2, ...]), ...]   (shuffle + sort por chave)
      │ 5. reduzir            (p, [v]) -> (p, soma)                   (Reducer)
      ▼
    contagem por palavra (em ordem de palavra, como sai do reducer)
      │ 6. ordenar_resultado   pós-MapReduce: count desc, word asc
      ▼
    wordcount.csv

A etapa 6 **não faz parte do paradigma**: o reducer entrega as chaves
ordenadas por palavra. Num cluster, a ordem por ``count`` exigiria um segundo
job (com ``count`` como chave) ou um único reducer final. Como o resultado
agregado é pequeno, aqui ela é feita em memória, depois do job.

Não há Hadoop nem rede no container: as tarefas de map rodam em sequência,
mas cada uma só enxerga o próprio split, como num cluster.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from itertools import groupby
from operator import itemgetter
from pathlib import Path

from mercadofacil.saida import escrever_csv

NOME_ARQUIVO = "titles.txt"
CABECALHO = ("word", "count")

# Tamanho do split, em linhas. Pequeno de propósito: com os 10 títulos da
# amostra, gera 3 splits e exercita o shuffle entre tarefas de map diferentes.
LINHAS_POR_SPLIT = 4

# O estágio sempre usa o combiner; o parâmetro existe para comparar nos testes.
USAR_COMBINER = True

# "utf-8-sig": igual a "utf-8" para arquivos sem BOM (como a amostra); se o
# arquivo vier com BOM, a assinatura é descartada em vez de grudar na primeira
# palavra ("\ufefftenis").
CODIFICACAO = "utf-8-sig"

Par = tuple[str, int]

log = logging.getLogger("mercadofacil.wordcount")


@dataclass(frozen=True)
class Metricas:
    """Volumes de cada etapa: mostram o efeito do combiner sem rede real."""

    splits: int
    pares_emitidos_pelo_map: int
    pares_no_shuffle: int
    palavras_distintas: int


# ------------------------------------------------------------------ 1. split
def dividir_em_splits(linhas: Iterable[str], linhas_por_split: int) -> list[list[str]]:
    """Divide a entrada em splits de **linhas inteiras**.

    No HDFS, o split é um intervalo de bytes e uma linha pode começar num
    bloco e terminar no seguinte; quem resolve é o leitor de registros
    (``LineRecordReader``), que termina de ler a linha no bloco seguinte e
    descarta a linha parcial no início do próprio split. Aqui o split já é
    feito por linha, então nenhuma linha é cortada.
    """
    if linhas_por_split < 1:
        raise ValueError("linhas_por_split deve ser >= 1")
    splits: list[list[str]] = []
    atual: list[str] = []
    for linha in linhas:
        atual.append(linha)
        if len(atual) == linhas_por_split:
            splits.append(atual)
            atual = []
    if atual:
        splits.append(atual)
    return splits


# ------------------------------------------------------------------ 2. map
def mapear(split: Sequence[str]) -> list[Par]:
    """Mapper: emite ``(palavra, 1)`` para cada token de cada linha do split.

    Tokens de ``str.split()``: separa por qualquer espaço em branco (espaços,
    tab, quebra de linha), descarta vazios e não altera maiúsculas nem
    pontuação (``"tenis,"`` e ``"tenis"`` são palavras diferentes).
    """
    return [(palavra, 1) for linha in split for palavra in linha.split()]


# ------------------------------------------------------------------ 3. combiner
def combinar(pares: Iterable[Par]) -> list[Par]:
    """Combiner: soma local dos pares de **uma** tarefa de map.

    Reduz o volume que iria pela rede no shuffle. É válido porque a soma é
    associativa e comutativa: somar em partes e depois somar as partes dá o
    mesmo total. A saída é ordenada por palavra, como no spill do Hadoop.
    """
    somas: dict[str, int] = {}
    for palavra, valor in pares:
        somas[palavra] = somas.get(palavra, 0) + valor
    return sorted(somas.items())


# ------------------------------------------------------------------ 4. shuffle
def embaralhar(saidas_dos_maps: Iterable[Iterable[Par]]) -> list[tuple[str, list[int]]]:
    """Shuffle + sort: junta as saídas de todos os maps e agrupa por chave.

    Reproduz o *sort-merge* do Hadoop: ordena todos os pares pela palavra e
    agrupa os valores de cada uma. O reducer recebe as chaves em ordem.
    """
    todos = [par for saida in saidas_dos_maps for par in saida]
    todos.sort(key=itemgetter(0))
    return [
        (palavra, [valor for _, valor in grupo])
        for palavra, grupo in groupby(todos, key=itemgetter(0))
    ]


# ------------------------------------------------------------------ 5. reduce
def reduzir(palavra: str, valores: Iterable[int]) -> Par:
    """Reducer: **soma** os valores da palavra.

    Soma, e não conta: com o combiner, os valores chegam como somas parciais
    (ex.: ``[3, 1, 2]``), e contar os itens daria 3 em vez de 6.
    """
    return palavra, sum(valores)


# ------------------------------------------------------------------ job
def contar_palavras(
    linhas: Iterable[str],
    linhas_por_split: int = LINHAS_POR_SPLIT,
    usar_combiner: bool = True,
) -> tuple[list[Par], Metricas]:
    """Executa o job MapReduce completo e devolve ``(contagens, métricas)``.

    As contagens saem na ordem do reducer (por palavra), ainda sem a
    ordenação final do contrato.
    """
    splits = dividir_em_splits(linhas, linhas_por_split)

    # Uma tarefa de map (e de combiner) por split; cada uma só vê o seu split.
    saidas_dos_maps: list[list[Par]] = []
    emitidos = 0
    for split in splits:
        pares = mapear(split)
        emitidos += len(pares)
        saidas_dos_maps.append(combinar(pares) if usar_combiner else pares)

    no_shuffle = sum(len(saida) for saida in saidas_dos_maps)
    grupos = embaralhar(saidas_dos_maps)
    contagens = [reduzir(palavra, valores) for palavra, valores in grupos]

    metricas = Metricas(
        splits=len(splits),
        pares_emitidos_pelo_map=emitidos,
        pares_no_shuffle=no_shuffle,
        palavras_distintas=len(contagens),
    )
    return contagens, metricas


# ------------------------------------------------------------------ 6. pós-MapReduce
def ordenar_resultado(contagens: Iterable[Par]) -> list[Par]:
    """Ordena por ``count`` decrescente e, no empate, por ``word`` crescente.

    Uma única chave ``(-count, word)``. A comparação de ``word`` é a do Python
    (por code point), não a alfabética do português: maiúsculas vêm antes de
    minúsculas, e letras acentuadas (``é``, ``ã``) vêm depois de ``z``.
    """
    return sorted(contagens, key=lambda par: (-par[1], par[0]))


# ------------------------------------------------------------------ estágio
def localizar_entrada(entrada: Path) -> Path:
    """Aceita o próprio ``titles.txt`` ou o diretório que o contém."""
    if entrada.is_dir():
        arquivo = entrada / NOME_ARQUIVO
        if not arquivo.is_file():
            raise FileNotFoundError(f"{NOME_ARQUIVO} não encontrado em {entrada}")
        return arquivo
    return entrada


def executar(entrada: Path, saida: Path) -> None:
    """Ponto de entrada do estágio (chamado pela CLI)."""
    arquivo = localizar_entrada(entrada)
    with arquivo.open(encoding=CODIFICACAO) as titulos:
        contagens, metricas = contar_palavras(titulos, usar_combiner=USAR_COMBINER)

    log.info(
        "MapReduce: %d splits; o map emitiu %d pares; %s, %d pares chegaram ao "
        "shuffle; %d palavras distintas",
        metricas.splits, metricas.pares_emitidos_pelo_map,
        "com o combiner" if USAR_COMBINER else "sem combiner",
        metricas.pares_no_shuffle, metricas.palavras_distintas,
    )
    escrever_csv(saida, CABECALHO, ordenar_resultado(contagens))
