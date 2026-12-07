"""Injeta sujeira conhecida num volume gerado, para a quarentena ter o que mostrar.

O gerar_dados.py produz dados limpos por construção (ids únicos, event_type
do domínio, preço positivo com 2 casas). Este script copia ``events.jsonl`` e
``products.parquet`` de um diretório gerado e altera uma fração das linhas,
com seed fixa, sem tocar na origem. Grava também um manifesto com a
quarentena **esperada** por motivo, que a execução local confere contra as
métricas do job.

Uso (na imagem da prova)::

    python aws-lab/scripts/sujar_dados.py --origem <gerado> --destino <raw> \\
        --manifesto <arquivo.json> [--taxa 0.01] [--seed 42]
"""

from __future__ import annotations

import argparse
import json
import random
import shutil
from collections import Counter
from pathlib import Path
from typing import Any, Callable

import pyarrow as pa
import pyarrow.parquet as pq

COLUNAS = ("event_id", "user_id", "product_id", "event_type", "price", "ts")


def _linha(evento: dict[str, Any]) -> str:
    """JSON com o preço escrito como está no dicionário (texto exato se for _Literal)."""
    partes = []
    for chave, valor in evento.items():
        texto = valor.texto if isinstance(valor, _Literal) else json.dumps(valor,
                                                                          ensure_ascii=False)
        partes.append(f"{json.dumps(chave)}: {texto}")
    return "{" + ", ".join(partes) + "}"


class _Literal:
    """Número escrito com um texto exato (ex.: ``12.341``)."""

    def __init__(self, texto: str) -> None:
        self.texto = texto


def _tres_casas(preco: float) -> _Literal:
    return _Literal(f"{preco:.2f}1")


# Mutação de uma linha → (linhas resultantes, motivos esperados na quarentena).
Mutacao = Callable[[str, dict[str, Any]], tuple[list[str], Counter]]


def _alterar(campo: str, valor: Any, motivo: str) -> Mutacao:
    def mutar(_texto: str, evento: dict[str, Any]) -> tuple[list[str], Counter]:
        novo = dict(evento)
        if valor is _REMOVER:
            del novo[campo]
        else:
            novo[campo] = valor(evento) if callable(valor) else valor
        return [_linha(novo)], Counter({motivo: 1})
    return mutar


_REMOVER = object()


def _json_quebrado(texto: str, _evento: dict[str, Any]) -> tuple[list[str], Counter]:
    return [texto[:-5]], Counter({"JSON_INVALIDO": 1})


def _retransmissao(texto: str, _evento: dict[str, Any]) -> tuple[list[str], Counter]:
    # Mantém a original e acrescenta uma cópia idêntica: fica uma na silver.
    return [texto, texto], Counter({"EVENT_ID_DUPLICADO": 1})


def _conflito(texto: str, evento: dict[str, Any]) -> tuple[list[str], Counter]:
    # Cópia com outro preço: as duas vão para a quarentena.
    copia = dict(evento, price=_Literal(f"{evento['price'] + 0.01:.2f}"))
    return [texto, _linha(copia)], Counter({"EVENT_ID_CONFLITANTE": 2})


def _linha_vazia(texto: str, _evento: dict[str, Any]) -> tuple[list[str], Counter]:
    return [texto, ""], Counter()  # linha vazia não é registro


MUTACOES: dict[str, Mutacao] = {
    "json_quebrado": _json_quebrado,
    "sem_event_id": _alterar("event_id", _REMOVER, "EVENT_ID_AUSENTE"),
    "user_id_texto": _alterar("user_id", "abc", "USER_ID_INVALIDO"),
    "product_id_nulo": _alterar("product_id", None, "PRODUCT_ID_AUSENTE"),
    "event_type_maiusculo": _alterar("event_type", lambda e: e["event_type"].upper(),
                                     "EVENT_TYPE_FORA_DO_DOMINIO"),
    "preco_texto": _alterar("price", "abc", "PRECO_INVALIDO"),
    "preco_negativo": _alterar("price", lambda e: _Literal(f"{-e['price']:.2f}"),
                               "PRECO_NEGATIVO"),
    "preco_3_casas": _alterar("price", lambda e: _tres_casas(e["price"]),
                              "PRECO_MAIS_DE_2_CASAS"),
    "sem_ts": _alterar("ts", _REMOVER, "TS_AUSENTE"),
    "retransmissao": _retransmissao,
    "conflito": _conflito,
    "linha_vazia": _linha_vazia,
}


def sujar_eventos(origem: Path, destino: Path, taxa: float,
                  rnd: random.Random) -> dict[str, Any]:
    """Copia o JSONL alterando cerca de ``taxa`` das linhas; devolve o esperado."""
    nomes = sorted(MUTACOES)
    esperado: Counter = Counter()
    aplicadas: Counter = Counter()
    registros = 0
    with origem.open(encoding="utf-8") as entrada, \
            destino.open("w", encoding="utf-8", newline="\n") as saida:
        for texto in entrada:
            texto = texto.rstrip("\n")
            if rnd.random() < taxa:
                nome = nomes[rnd.randrange(len(nomes))]
                linhas, motivos = MUTACOES[nome](texto, json.loads(texto))
                aplicadas[nome] += 1
                esperado.update(motivos)
            else:
                linhas = [texto]
            for linha in linhas:
                saida.write(linha + "\n")
                registros += bool(linha.strip())
    quarentena = sum(esperado.values())
    return {"registros_raw": registros, "silver": registros - quarentena,
            "quarentena": quarentena, "por_motivo": dict(sorted(esperado.items())),
            "linhas_vazias": aplicadas["linha_vazia"],
            "mutacoes_aplicadas": dict(sorted(aplicadas.items()))}


def sujar_produtos(origem: Path, destino: Path, n: int, rnd: random.Random) -> dict[str, Any]:
    """Altera ``n`` produtos de cada tipo; a duplicata vai para o **fim** do arquivo.

    No fim, a cópia é a segunda ocorrência: fica a original (a primeira do
    arquivo, mesma regra do ``sql``) e a cópia vai para a quarentena.
    """
    tabela = pq.read_table(origem)
    linhas = tabela.to_pylist()
    indices = rnd.sample(range(len(linhas)), 3 * n)
    esperado: Counter = Counter()
    for i in indices[:n]:
        linhas[i]["category"] = ""
        esperado["CATEGORIA_AUSENTE"] += 1
    for i in indices[n:2 * n]:
        linhas[i]["price"] = -abs(linhas[i]["price"])
        esperado["PRECO_NEGATIVO"] += 1
    copias = []
    for i in indices[2 * n:]:
        copias.append(dict(linhas[i], category=linhas[i]["category"] + "_copia"))
        esperado["PRODUCT_ID_DUPLICADO"] += 1
    linhas.extend(copias)
    pq.write_table(pa.Table.from_pylist(linhas, schema=tabela.schema), destino,
                   compression="snappy")
    quarentena = sum(esperado.values())
    return {"registros_raw": len(linhas), "silver": len(linhas) - quarentena,
            "quarentena": quarentena, "por_motivo": dict(sorted(esperado.items()))}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--origem", type=Path, required=True)
    parser.add_argument("--destino", type=Path, required=True)
    parser.add_argument("--manifesto", type=Path, required=True)
    parser.add_argument("--taxa", type=float, default=0.01)
    parser.add_argument("--produtos-por-tipo", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)

    rnd = random.Random(args.seed)
    args.destino.mkdir(parents=True, exist_ok=True)
    manifesto = {
        "seed": args.seed, "taxa": args.taxa,
        "events": sujar_eventos(args.origem / "events.jsonl",
                                args.destino / "events.jsonl", args.taxa, rnd),
        "products": sujar_produtos(args.origem / "products.parquet",
                                   args.destino / "products.parquet",
                                   args.produtos_por_tipo, rnd),
    }
    # O resto do raw é copiado sem alteração (o raw guarda tudo o que chegou).
    for arquivo in sorted(args.origem.iterdir()):
        if arquivo.is_file() and not (args.destino / arquivo.name).exists():
            shutil.copy2(arquivo, args.destino / arquivo.name)
    args.manifesto.write_text(json.dumps(manifesto, indent=2, sort_keys=True) + "\n",
                              encoding="utf-8")
    print(json.dumps(manifesto, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
