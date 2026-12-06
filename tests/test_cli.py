"""Testes da interface de execução (run.sh e mercadofacil.cli)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from mercadofacil import cli, estagios

RAIZ = Path(__file__).resolve().parents[1]
RUN_SH = RAIZ / "run.sh"
AMOSTRA = RAIZ / "data" / "amostra"


def _run_sh(*args: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    """Executa o run.sh de um diretório qualquer, com o Python atual."""
    ambiente = {**os.environ, "PYTHON": sys.executable}
    return subprocess.run(
        [str(RUN_SH), *args], cwd=cwd, env=ambiente,
        capture_output=True, text=True, timeout=60,
    )


# --------------------------------------------------------------- registro
def test_registro_tem_os_11_estagios_do_enunciado() -> None:
    assert set(estagios.ESTAGIOS) == {
        "wordcount", "stream", "nosql", "rdd", "sql", "ml", "nlp",
        "dw", "viz", "pipeline", "api",
    }
    assert estagios.ESTAGIOS_SEM_SAIDA == {"api"}


# --------------------------------------------------------------- run.sh (processo real)
def test_run_sh_e_executavel() -> None:
    assert os.access(RUN_SH, os.X_OK)


def test_estagio_desconhecido_retorna_2(tmp_path: Path) -> None:
    r = _run_sh("xpto", "--input", str(AMOSTRA), "--output", "x.csv", cwd=tmp_path)
    assert r.returncode == 2
    assert "estágio desconhecido" in r.stderr


def test_sem_argumentos_retorna_2(tmp_path: Path) -> None:
    assert _run_sh(cwd=tmp_path).returncode == 2


def test_sem_output_retorna_2(tmp_path: Path) -> None:
    r = _run_sh("rdd", "--input", str(AMOSTRA), cwd=tmp_path)
    assert r.returncode == 2
    assert "exige --output" in r.stderr


def test_entrada_inexistente_retorna_1(tmp_path: Path) -> None:
    r = _run_sh("rdd", "--input", "/nao/existe", "--output", "x.csv", cwd=tmp_path)
    assert r.returncode == 1
    assert "entrada inexistente" in r.stderr


def test_entrada_relativa_ao_diretorio_de_quem_chama(tmp_path: Path) -> None:
    # Chamado de outro diretório, um caminho relativo inexistente ali deve falhar,
    # provando que o run.sh não troca o diretório de trabalho.
    r = _run_sh("rdd", "--input", "data/amostra", "--output", "x.csv", cwd=tmp_path)
    assert r.returncode == 1


@pytest.mark.parametrize("nome", sorted(set(estagios.ESTAGIOS) - {"api"}))
def test_estagio_nao_implementado_retorna_1(nome: str, tmp_path: Path) -> None:
    # Vale enquanto o estágio não existir; quando um bloco o implementar,
    # este caso passa a ser coberto pelos testes do próprio estágio.
    modulo = RAIZ / "src" / "mercadofacil" / "estagios" / f"{nome}.py"
    if modulo.exists():
        pytest.skip(f"estágio {nome} já implementado")
    r = _run_sh(nome, "--input", str(AMOSTRA), "--output",
                str(tmp_path / "s.out"), cwd=tmp_path)
    assert r.returncode == 1
    assert "não implementado" in r.stderr


# --------------------------------------------------------------- caminho de sucesso (em processo)
def test_sucesso_grava_saida_e_retorna_0(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    chamadas: list[tuple[Path, Path]] = []

    def falso(entrada: Path, saida: Path) -> None:
        chamadas.append((entrada, saida))
        saida.write_text("ok\n", encoding="utf-8")

    monkeypatch.setattr(estagios, "carregar", lambda nome: falso)
    destino = tmp_path / "novo" / "saida.csv"  # pai criado pela CLI
    codigo = cli.main(["rdd", "--input", str(AMOSTRA), "--output", str(destino)])
    assert codigo == 0
    assert chamadas == [(AMOSTRA, destino)]
    assert destino.read_text(encoding="utf-8") == "ok\n"


def test_estagio_que_nao_grava_saida_retorna_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(estagios, "carregar", lambda nome: lambda e, s: None)
    codigo = cli.main(["rdd", "--input", str(AMOSTRA), "--output", str(tmp_path / "x.csv")])
    assert codigo == 1


def test_excecao_no_estagio_retorna_1(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def explode(entrada: Path, saida: Path) -> None:
        raise RuntimeError("falha simulada")

    monkeypatch.setattr(estagios, "carregar", lambda nome: explode)
    codigo = cli.main(["rdd", "--input", str(AMOSTRA), "--output", str(tmp_path / "x.csv")])
    assert codigo == 1


def test_api_recebe_porta_e_nao_exige_output(monkeypatch: pytest.MonkeyPatch) -> None:
    recebido: list[tuple[Path, int]] = []
    monkeypatch.setattr(estagios, "carregar",
                        lambda nome: lambda e, p: recebido.append((e, p)))
    assert cli.main(["api", "--input", str(AMOSTRA)]) == 0
    assert cli.main(["api", "--input", str(AMOSTRA), "--port", "9000"]) == 0
    assert recebido == [(AMOSTRA, 8000), (AMOSTRA, 9000)]


def test_dependencia_ausente_dentro_do_estagio_nao_vira_nao_implementado(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import importlib

    def falha(nome: str):
        raise ModuleNotFoundError("No module named 'lib_x'", name="lib_x")

    monkeypatch.setattr(importlib, "import_module", falha)
    with pytest.raises(ModuleNotFoundError):
        estagios.carregar("rdd")
