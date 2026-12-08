"""Testes do mascarador dos exports de IA (scripts/mascarar_export.py)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "mascarar_export", RAIZ / "scripts" / "mascarar_export.py")
assert _spec and _spec.loader
modulo = importlib.util.module_from_spec(_spec)
sys.modules["mascarar_export"] = modulo
_spec.loader.exec_module(modulo)

# Conta fictícia: o número real nunca entra no repositório.
CONTA = "123456789012"
# Chave fictícia montada em partes: escrita inteira, tem o formato exato de
# uma chave temporária da AWS e dispara o secret scanning do GitHub.
CHAVE_FICTICIA = "ASIA" + "ABCDEFGHIJKLMNOP"


def test_conta_em_todos_os_formatos() -> None:
    texto = (f"arn:aws:iam::{CONTA}:role/LabRole\n"
             "ID da conta: 1234-5678-9012\n"
             "id=arn:aws:cloudformation:us-east-1:123456...\n"
             f"c242797a4567l1w{CONTA}\n")
    saida, contagem = modulo.mascarar(texto)
    assert "123456" not in saida and "5678" not in saida
    assert contagem == {"conta encurtada": 1, "conta com hífens": 1, "conta": 2}


def test_segredos() -> None:
    saida, _ = modulo.mascarar("aws_secret_access_key=abc/DEF+123\n"
                               "aws_session_token = tokenFicticio123\n"
                               f"chave {CHAVE_FICTICIA}\n")
    assert "abc/DEF" not in saida and "tokenFicticio" not in saida
    assert CHAVE_FICTICIA not in saida


def test_caminhos_da_maquina() -> None:
    saida, _ = modulo.mascarar(
        "-v /home/fulano/desenvolvimento/prova_bigdata_implementador:/app "
        "/tmp/claude-1000/s/abc/scratchpad/x.png /mnt/c/Users/fulano/.aws "
        "~/faculdade e /home/fulano/outro")
    assert "fulano" not in saida and "claude-1000" not in saida
    assert "<projeto>:/app" in saida and "<tmp>" in saida and "<windows>/.aws" in saida


def test_preserva_numeros_que_nao_sao_conta() -> None:
    texto = ("653947457 B, ts 1704067200, 10000009999989999.99, "
             "984256527, evt-000000000001, 2026-12-08")
    saida, contagem = modulo.mascarar(texto)
    assert saida == texto and contagem == {}


def test_verificar_nao_altera_e_sinaliza(tmp_path: Path) -> None:
    arquivo = tmp_path / "sessao.md"
    arquivo.write_text(f"conta {CONTA}\n", encoding="utf-8")
    assert modulo.main(["--verificar", str(arquivo)]) == 1
    assert CONTA in arquivo.read_text(encoding="utf-8")
    assert modulo.main([str(arquivo)]) == 0
    assert modulo.main(["--verificar", str(arquivo)]) == 0
