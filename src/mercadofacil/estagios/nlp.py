"""Estágio ``nlp``: contagem de tokens e sentimento por léxico.

Contrato (README, "NLP"):

- entrada: ``reviews.jsonl``; saída: ``sentiment.csv`` com cabeçalho
  ``review_id,tokens,sentiment``;
- ``tokens`` = quantidade de tokens de ``text``, separando por espaço em branco;
- ``sentiment``: conta os tokens positivos e negativos do léxico; mais
  positivos dá ``pos``, mais negativos dá ``neg``, empate (inclusive 0 a 0)
  dá ``neu``;
- ordenação por ``review_id`` crescente.

Fluxo::

    reviews.jsonl ─ linha a linha ─► (review_id, text) válidos, sem duplicatas
        ─ text.split() ─► tokens ─ casamento exato com o léxico ─► (pos, neg)
        ─ sorted(review_id) ─► sentiment.csv

Leitura do contrato: **um token só**. O token que é contado é o mesmo que é
comparado com o léxico, sem normalizar caixa, acento nem pontuação. Assim,
``"não gostei"`` dá ``pos`` (``"não"`` não é ``"nao"``) e ``"Ótima!"`` não
casa com ``otima``. Os tokens que casariam depois de uma normalização
aparecem num aviso de diagnóstico, sem mudar a saída.

Sem Spark: a tarefa é linha a linha, sem junção nem agregação entre linhas.
"""

from __future__ import annotations

import json
import logging
import string
import unicodedata
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from mercadofacil.saida import escrever_csv

NOME_ARQUIVO = "reviews.jsonl"
CABECALHO = ("review_id", "tokens", "sentiment")
# "utf-8-sig": igual a "utf-8" sem BOM; com BOM, não o deixa no primeiro token.
CODIFICACAO = "utf-8-sig"

# Léxico do contrato, sem acento e em minúsculas, como está no README.
POSITIVOS: frozenset[str] = frozenset(
    "excelente adorei recomendo otima rapida satisfeito perfeito funcionou "
    "bem gostei muito bastante super qualidade".split()
)
NEGATIVOS: frozenset[str] = frozenset(
    "pessimo quebrou nao ruim defeito horrivel decepcionado fraco perda".split()
)

POS, NEG, NEU = "pos", "neg", "neu"

log = logging.getLogger("mercadofacil.nlp")


@dataclass(frozen=True)
class Review:
    """Uma linha da saída."""

    review_id: str
    tokens: int
    sentiment: str


@dataclass
class Contadores:
    """O que ficou fora da saída ou mudou de valor, para o log."""

    linhas_invalidas: int = 0
    sem_chave: int = 0
    duplicadas: int = 0
    texto_ausente: int = 0
    texto_nulo: int = 0
    texto_nao_string: int = 0
    casariam_normalizados: Counter[str] = field(default_factory=Counter)


# ------------------------------------------------------------------ regra
def tokenizar(texto: str) -> list[str]:
    """Separa por qualquer espaço em branco (espaço, tab, quebra de linha).

    ``str.split()`` sem argumento, como no ``wordcount`` (B3): não gera
    tokens vazios com espaços duplos nem nas pontas.
    """
    return texto.split()


def classificar(tokens: Iterable[str]) -> str:
    """Conta tokens positivos e negativos (casamento exato) e decide."""
    positivos = negativos = 0
    for token in tokens:
        if token in POSITIVOS:
            positivos += 1
        elif token in NEGATIVOS:
            negativos += 1
    if positivos > negativos:
        return POS
    if negativos > positivos:
        return NEG
    return NEU


def normalizar_para_diagnostico(token: str) -> str:
    """Caixa, acento e pontuação nas pontas. **Só para o aviso**, não para a saída."""
    sem_acento = "".join(
        c for c in unicodedata.normalize("NFKD", token.casefold())
        if not unicodedata.combining(c)
    )
    return sem_acento.strip(string.punctuation)


def _casaria_normalizado(token: str) -> bool:
    if token in POSITIVOS or token in NEGATIVOS:
        return False
    normalizado = normalizar_para_diagnostico(token)
    return normalizado in POSITIVOS or normalizado in NEGATIVOS


# ------------------------------------------------------------------ leitura
def _texto(registro: dict[str, Any], contadores: Contadores) -> str:
    """``text`` ausente, nulo ou não string vira texto vazio (0 tokens, neu)."""
    if "text" not in registro:
        contadores.texto_ausente += 1
        return ""
    texto = registro["text"]
    if texto is None:
        contadores.texto_nulo += 1
        return ""
    if not isinstance(texto, str):
        contadores.texto_nao_string += 1
        return ""
    return texto


def analisar(linhas: Iterable[str], contadores: Contadores | None = None) -> list[Review]:
    """Aplica a regra a cada review válida e devolve a saída já ordenada.

    - linha vazia: ignorada;
    - JSON inválido ou que não é objeto: descartado, com contagem;
    - ``review_id`` ausente, nulo, vazio ou que não é texto (o gerador define
      ``review_id`` como texto): sem chave válida, descartado com contagem;
    - ``review_id`` repetido: fica a primeira ocorrência;
    - ``text`` ausente, nulo ou não string: o registro continua, com 0 tokens
      e ``neu``.
    """
    contadores = contadores if contadores is not None else Contadores()
    vistos: set[str] = set()
    reviews: list[Review] = []
    for linha in linhas:
        if not linha.strip():
            continue
        try:
            registro = json.loads(linha)
        except json.JSONDecodeError:
            registro = None
        if not isinstance(registro, dict):
            contadores.linhas_invalidas += 1
            continue
        review_id = registro.get("review_id")
        if not isinstance(review_id, str) or not review_id.strip():
            contadores.sem_chave += 1
            continue
        if review_id in vistos:
            contadores.duplicadas += 1
            continue
        vistos.add(review_id)

        tokens = tokenizar(_texto(registro, contadores))
        contadores.casariam_normalizados.update(t for t in tokens if _casaria_normalizado(t))
        reviews.append(Review(review_id, len(tokens), classificar(tokens)))
    # Crescente por review_id, como texto (ordem de code point).
    reviews.sort(key=lambda r: r.review_id)
    return reviews


def contar_sentimentos(reviews: Iterable[Review]) -> dict[str, int]:
    """``{"neg": n, "neu": n, "pos": n}``, sempre com as 3 chaves (pipeline, B9)."""
    contagem = Counter(r.sentiment for r in reviews)
    return {chave: contagem.get(chave, 0) for chave in (NEG, NEU, POS)}


# ------------------------------------------------------------------ estágio
def localizar_entrada(entrada: Path) -> Path:
    """Aceita o próprio ``reviews.jsonl`` ou o diretório que o contém."""
    if entrada.is_dir():
        arquivo = entrada / NOME_ARQUIVO
        if not arquivo.is_file():
            raise FileNotFoundError(f"{NOME_ARQUIVO} não encontrado em {entrada}")
        return arquivo
    return entrada


def _avisar(c: Contadores) -> None:
    if c.linhas_invalidas:
        log.warning("%d linhas inválidas (JSON quebrado ou não objeto) descartadas",
                    c.linhas_invalidas)
    if c.sem_chave:
        log.warning("%d reviews sem review_id válido (ausente, nulo, vazio ou não texto) "
                    "descartadas", c.sem_chave)
    if c.duplicadas:
        log.warning("%d reviews com review_id repetido: fica a primeira ocorrência",
                    c.duplicadas)
    for quantidade, motivo in ((c.texto_ausente, "sem o campo text"),
                               (c.texto_nulo, "com text nulo"),
                               (c.texto_nao_string, "com text que não é texto")):
        if quantidade:
            log.warning("%d reviews %s: ficam com 0 tokens e neu", quantidade, motivo)
    if c.casariam_normalizados:
        exemplos = ", ".join(repr(t) for t, _ in c.casariam_normalizados.most_common(3))
        log.warning(
            "%d tokens não casam com o léxico, mas casariam sem caixa, acento ou "
            "pontuação (ex.: %s); a saída usa o casamento exato",
            sum(c.casariam_normalizados.values()), exemplos,
        )


def executar(entrada: Path, saida: Path) -> None:
    """Ponto de entrada do estágio (chamado pela CLI)."""
    arquivo = localizar_entrada(entrada)
    contadores = Contadores()
    with arquivo.open(encoding=CODIFICACAO) as linhas:
        reviews = analisar(linhas, contadores)
    _avisar(contadores)
    total = escrever_csv(
        saida, CABECALHO, ((r.review_id, r.tokens, r.sentiment) for r in reviews)
    )
    log.info("%d reviews; sentimentos %s", total, contar_sentimentos(reviews))
