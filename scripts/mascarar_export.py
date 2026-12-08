"""Mascara dados da conta AWS e caminhos da máquina nos exports das sessões de IA.

Os exports de ``docs/ia/`` reproduzem a conversa inteira, inclusive saídas de
comandos da sessão no Learner Lab. O fork é público, então, antes do commit,
este script troca no próprio arquivo:

- o número da conta (12 dígitos, também com hífens, como o console mostra);
- o ARN que o Terraform encurta (``us-east-1:033871...``);
- chaves de acesso (``AKIA``/``ASIA``) e valores de ``aws_secret_access_key`` e
  ``aws_session_token``;
- caminhos absolutos da máquina (``/home/<usuário>/...``, ``/tmp/claude-...``,
  ``/mnt/c/Users/<usuário>``).

O nome e o RA ficam: o estudante decidiu mantê-los (a identidade ``voclabs``
dos prints os contém).

Uso::

    python3 scripts/mascarar_export.py docs/ia/*.md              # mascara
    python3 scripts/mascarar_export.py --verificar docs/ia/*.md  # só confere

Com ``--verificar``, sai com código 1 se ainda houver algo a mascarar.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

REGRAS: list[tuple[str, re.Pattern[str], str]] = [
    ("chave de acesso", re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"), "********************"),
    ("segredo ou token",
     re.compile(r"(?i)(aws_secret_access_key|aws_session_token)(\s*[=:]\s*)\S+"),
     r"\1\2********"),
    ("conta encurtada", re.compile(r"(us-east-1:)\d{3,11}\.\.\."), r"\1***..."),
    ("conta com hífens", re.compile(r"(?<!\d)\d{4}-\d{4}-\d{4}(?!\d)"), "****-****-****"),
    # "-" antes fica de fora: os ids da fonte têm 12 dígitos ("evt-000000000001").
    ("conta", re.compile(r"(?<![\d-])\d{12}(?!\d)"), "************"),
    ("caminho da máquina",
     re.compile(r"/(?:home|Users)/[^/\s`'\")]+/desenvolvimento/prova_bigdata_implementador"),
     "<projeto>"),
    ("caminho da máquina", re.compile(r"/tmp/claude-\d+(?:/[^\s`'\")]*)?"), "<tmp>"),
    ("caminho da máquina", re.compile(r"/mnt/c/Users/[^/\s`'\")]+"), "<windows>"),
    ("caminho da máquina", re.compile(r"/home/[^/\s`'\")]+"), "~"),
]


def mascarar(texto: str) -> tuple[str, dict[str, int]]:
    """Aplica as regras em ordem e devolve o texto e as trocas por regra."""
    contagem: dict[str, int] = {}
    for nome, padrao, troca in REGRAS:
        texto, n = padrao.subn(troca, texto)
        if n:
            contagem[nome] = contagem.get(nome, 0) + n
    return texto, contagem


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("arquivos", nargs="+", type=Path)
    parser.add_argument("--verificar", action="store_true",
                        help="não altera; sai com 1 se houver algo a mascarar")
    args = parser.parse_args(argv)
    pendente = False
    for arquivo in args.arquivos:
        texto = arquivo.read_text(encoding="utf-8")
        novo, contagem = mascarar(texto)
        resumo = ", ".join(f"{k}: {v}" for k, v in contagem.items()) or "nada"
        if args.verificar:
            pendente |= bool(contagem)
            print(f"{arquivo}: {resumo}")
        else:
            if novo != texto:
                arquivo.write_text(novo, encoding="utf-8")
            print(f"{arquivo}: mascarado ({resumo})")
    return 1 if pendente else 0


if __name__ == "__main__":
    sys.exit(main())
