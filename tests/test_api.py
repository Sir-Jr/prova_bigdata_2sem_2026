"""Testes da API com o servidor numa thread do pytest (porta 0, rápidos).

Rotas, erros, HEAD, cabeçalhos, concorrência e carga dos arquivos. O ciclo de
vida do processo (sinais, porta em uso, prontidão em 30 s) fica em
test_api_processo.py, que sobe a API pelo run.sh.
"""

from __future__ import annotations

import csv
import hashlib
import http.client
import json
import logging
import socket
import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote

import pytest

from mercadofacil import cli
from mercadofacil.estagios import api
from mercadofacil.saida import escrever_csv, escrever_json, serializar_json

AMOSTRA = Path(__file__).resolve().parents[1] / "data" / "amostra"

# Arquivos feitos à mão para os casos de borda: acento, espaço, barra no nome,
# receita negativa e uma acima de 2**53, que um float não representa
# (12345678901234567.89 viraria "12345678901234568.00"): o texto do arquivo
# precisa ser repassado sem passar por float.
RECEITAS = [
    ("eletrônicos", "12345678901234567.89"),
    ("casa e jardim", "-5.25"),
    ("a/b", "10.10"),
    ("Zebra", "1.00"),
    ("livros", "250.50"),
]
TOP = [("eletrônicos", "12345678901234567.89", "1"), ("livros", "250.50", "2"),
       ("a/b", "10.10", "3")]
PAINEL = [("livros", "250.50", "2", "0.00"), ("eletrônicos", "12345678901234567.89", "1", "99.99"),
          ("a/b", "10.10", "3", "0.00")]
RESUMO = {"top_category": "eletrônicos", "ml_accuracy": 0.9444,
          "event_counts": {"view": 40, "purchase": 6}, "categorias_ranqueadas": ["eletrônicos"]}


def _gravar_entrada(pasta: Path) -> Path:
    pasta.mkdir(parents=True, exist_ok=True)
    escrever_csv(pasta / api.ARQUIVO_RECEITA, api.CABECALHO_RECEITA, RECEITAS)
    escrever_csv(pasta / api.ARQUIVO_TOP, api.CABECALHO_TOP, TOP)
    escrever_csv(pasta / api.ARQUIVO_PAINEL, api.CABECALHO_PAINEL, PAINEL)
    escrever_json(pasta / api.ARQUIVO_RESUMO, RESUMO)
    return pasta


@pytest.fixture
def entrada(tmp_path: Path) -> Path:
    return _gravar_entrada(tmp_path / "entrada")


class Cliente:
    """Servidor numa thread e requisições por http.client."""

    def __init__(self, dados: api.Dados) -> None:
        self.servidor = api.criar_servidor(dados, 0, "127.0.0.1")
        self.porta = self.servidor.server_port
        # poll_interval curto: o shutdown() espera até um intervalo inteiro.
        self.laco = threading.Thread(target=self.servidor.serve_forever,
                                     kwargs={"poll_interval": 0.05}, daemon=True)
        self.laco.start()

    def pedir(self, metodo: str, caminho: str) -> tuple[int, dict[str, str], bytes]:
        conexao = http.client.HTTPConnection("127.0.0.1", self.porta, timeout=5)
        try:
            conexao.request(metodo, caminho)
            resposta = conexao.getresponse()
            return resposta.status, dict(resposta.getheaders()), resposta.read()
        finally:
            conexao.close()

    def json(self, caminho: str) -> tuple[int, object]:
        status, _, corpo = self.pedir("GET", caminho)
        return status, json.loads(corpo.decode("utf-8"))

    def encerrar(self) -> None:
        self.servidor.shutdown()
        self.servidor.server_close()


@pytest.fixture
def cliente(entrada: Path) -> Iterator[Cliente]:
    c = Cliente(api.carregar(entrada))
    yield c
    c.encerrar()


# ------------------------------------------------------------------ rotas
def test_health(cliente: Cliente) -> None:
    status, cabecalhos, corpo = cliente.pedir("GET", "/health")
    assert status == 200
    assert json.loads(corpo) == {"status": "ok"}
    assert cabecalhos["Content-Type"] == "application/json; charset=utf-8"
    assert int(cabecalhos["Content-Length"]) == len(corpo)


def test_receita_por_categoria_ordenada_e_com_texto_do_arquivo(cliente: Cliente) -> None:
    status, corpo = cliente.json("/receita-por-categoria")
    assert status == 200
    # Ordem por code point: maiúscula antes de minúscula, "a/b" antes de "casa".
    assert corpo == [{"category": c, "revenue": r} for c, r in sorted(RECEITAS)]
    assert [item["category"] for item in corpo] == ["Zebra", "a/b", "casa e jardim",
                                                     "eletrônicos", "livros"]


@pytest.mark.parametrize(("categoria", "receita"), RECEITAS)
def test_uma_categoria_por_percent_encoding(cliente: Cliente, categoria: str,
                                            receita: str) -> None:
    status, corpo = cliente.json("/receita-por-categoria/" + quote(categoria, safe=""))
    assert status == 200
    assert corpo == {"category": categoria, "revenue": receita}


@pytest.mark.parametrize("caminho", [
    "/receita-por-categoria/Livros",       # maiúscula: comparação exata
    "/receita-por-categoria/",             # categoria vazia
    "/receita-por-categoria/inexistente",
])
def test_categoria_inexistente_404_json(cliente: Cliente, caminho: str) -> None:
    status, corpo = cliente.json(caminho)
    assert status == 404
    assert list(corpo) == ["erro"] and "categoria não encontrada" in corpo["erro"]


def test_mais_nao_vira_espaco_no_caminho(entrada: Path) -> None:
    (entrada / api.ARQUIVO_RECEITA).write_text(
        "category,revenue\na+b,1.00\na b,2.00\n", encoding="utf-8")
    dados = api.carregar(entrada)
    for caminho, categoria in [("a+b", "a+b"), ("a%2Bb", "a+b"), ("a%20b", "a b")]:
        resposta = api.resolver(dados, "GET", "/receita-por-categoria/" + caminho)
        assert json.loads(resposta.corpo)["category"] == categoria


def test_percent_encoding_invalido_400(cliente: Cliente) -> None:
    status, corpo = cliente.json("/receita-por-categoria/%FF")
    assert status == 400 and "erro" in corpo


def test_top_categorias_do_painel_por_rank(cliente: Cliente) -> None:
    status, cabecalhos, corpo = cliente.pedir("GET", "/top-categorias")
    assert status == 200
    esperado = [{"category": c, "revenue": r, "rank": int(k), "pct_share": p}
                for c, r, k, p in sorted(PAINEL, key=lambda linha: int(linha[2]))]
    assert json.loads(corpo) == esperado
    assert all(type(item["rank"]) is int for item in json.loads(corpo))
    # Chaves ordenadas dentro de cada objeto: o texto é o de serializar_json.
    assert corpo.decode("utf-8") == serializar_json(esperado)


def test_resumo_sai_com_os_mesmos_bytes_do_arquivo(cliente: Cliente, entrada: Path) -> None:
    status, _, corpo = cliente.pedir("GET", "/resumo")
    assert status == 200
    assert corpo == (entrada / api.ARQUIVO_RESUMO).read_bytes()


def test_resumo_desordenado_sai_ordenado(entrada: Path) -> None:
    (entrada / api.ARQUIVO_RESUMO).write_text('{"b": 1, "a": {"d": 2, "c": 3}}',
                                             encoding="utf-8")
    resposta = api.resolver(api.carregar(entrada), "GET", "/resumo")
    assert resposta.corpo.decode("utf-8") == serializar_json({"a": {"c": 3, "d": 2}, "b": 1})


# ------------------------------------------------------------------ caminhos e métodos
@pytest.mark.parametrize("caminho", ["/", "/healthz", "/health/", "/top-categorias/",
                                     "/receita-por-categoria/livros/extra", "/HEALTH"])
def test_caminho_inexistente_404_json(cliente: Cliente, caminho: str) -> None:
    status, corpo = cliente.json(caminho)
    assert status == 404
    assert corpo == {"erro": f"caminho inexistente: {caminho}"}


def test_alvo_com_barra_dupla_e_um_caminho_nao_uma_url(entrada: Path,
                                                       cliente: Cliente) -> None:
    # No resolver, "//health" é um caminho inexistente (o urlsplit o leria como
    # host "health" e caminho vazio). Pela rede, o http.server já reduz as
    # barras iniciais a uma (proteção contra redirecionamento aberto).
    resposta = api.resolver(api.carregar(entrada), "GET", "//receita-por-categoria/livros")
    assert json.loads(resposta.corpo) == {
        "erro": "caminho inexistente: //receita-por-categoria/livros"}
    assert cliente.json("//health") == (200, {"status": "ok"})


def test_query_string_e_ignorada(cliente: Cliente) -> None:
    assert cliente.json("/health?x=1") == (200, {"status": "ok"})
    assert cliente.json("/receita-por-categoria/livros?x=1")[0] == 200


@pytest.mark.parametrize("metodo", ["POST", "PUT", "DELETE", "PATCH", "OPTIONS", "FOO"])
@pytest.mark.parametrize("caminho", ["/health", "/resumo", "/receita-por-categoria/livros"])
def test_metodo_nao_permitido_405_json(cliente: Cliente, metodo: str, caminho: str) -> None:
    status, cabecalhos, corpo = cliente.pedir(metodo, caminho)
    assert status == 405
    assert cabecalhos["Allow"] == "GET, HEAD"
    assert json.loads(corpo)["erro"] == f"método {metodo} não permitido; use GET ou HEAD"
    assert cabecalhos["Content-Type"] == "application/json; charset=utf-8"
    assert set(json.loads(corpo)) == {"erro"}


def test_caminho_inexistente_vem_antes_do_metodo(cliente: Cliente) -> None:
    status, _, corpo = cliente.pedir("POST", "/nao-existe")
    assert status == 404 and "caminho inexistente" in json.loads(corpo)["erro"]


@pytest.mark.parametrize("caminho", ["/health", "/receita-por-categoria",
                                     "/receita-por-categoria/livros", "/top-categorias",
                                     "/resumo", "/nao-existe"])
def test_head_igual_ao_get_sem_corpo(cliente: Cliente, caminho: str) -> None:
    status_get, cab_get, corpo_get = cliente.pedir("GET", caminho)
    status_head, cab_head, corpo_head = cliente.pedir("HEAD", caminho)
    assert status_head == status_get
    assert corpo_head == b""
    for nome in ("Content-Type", "Content-Length"):
        assert cab_head[nome] == cab_get[nome]
    assert int(cab_head["Content-Length"]) == len(corpo_get)


def _bruto(porta: int, dados: bytes) -> bytes:
    """Requisição por socket, sem cliente HTTP (o http.client descarta o
    corpo de uma resposta a HEAD, então não serve para provar que ele não veio)."""
    with socket.create_connection(("127.0.0.1", porta), timeout=5) as conexao:
        conexao.sendall(dados)
        partes = []
        while parte := conexao.recv(4096):
            partes.append(parte)
    return b"".join(partes)


@pytest.mark.parametrize("caminho", ["/health", "/resumo", "/nao-existe"])
def test_head_nao_envia_bytes_de_corpo(cliente: Cliente, caminho: str) -> None:
    resposta = _bruto(cliente.porta, f"HEAD {caminho} HTTP/1.0\r\n\r\n".encode())
    cabeca, separador, corpo = resposta.partition(b"\r\n\r\n")
    assert separador and corpo == b""
    assert b"Content-Length: 0" not in cabeca


def test_requisicao_malformada_400_em_json(cliente: Cliente) -> None:
    resposta = _bruto(cliente.porta, b"GET /a b HTTP/1.0\r\n\r\n")
    cabeca, _, corpo = resposta.partition(b"\r\n\r\n")
    assert cabeca.startswith(b"HTTP/1.0 400")
    assert b"application/json; charset=utf-8" in cabeca
    assert json.loads(corpo) == {"erro": "requisição inválida"}


def test_excecao_no_handler_vira_500_json(cliente: Cliente, monkeypatch: pytest.MonkeyPatch,
                                          caplog: pytest.LogCaptureFixture) -> None:
    def explode(*_: object) -> api.Resposta:
        raise RuntimeError("falha simulada")

    monkeypatch.setattr(api, "resolver", explode)
    with caplog.at_level(logging.ERROR, logger="mercadofacil.api"):
        status, corpo = cliente.json("/health")
    assert (status, corpo) == (500, {"erro": "erro interno"})
    assert "falha simulada" in caplog.text


# ------------------------------------------------------------------ concorrência
def test_conexao_pendurada_nao_bloqueia_outra(cliente: Cliente) -> None:
    # Um cliente manda meia requisição e para. Num servidor sequencial, o
    # /health abaixo esperaria o timeout da conexão pendurada (10 s) e
    # estouraria os 2 s do cliente; num concorrente, responde na hora.
    assert api.TIMEOUT_CONEXAO > 2 * 2
    pendurado = socket.create_connection(("127.0.0.1", cliente.porta), timeout=5)
    try:
        pendurado.sendall(b"GET /health HTTP/1.1\r\nHost: x\r\n")  # sem a linha vazia
        conexao = http.client.HTTPConnection("127.0.0.1", cliente.porta, timeout=2)
        conexao.request("GET", "/health")
        assert conexao.getresponse().status == 200
        conexao.close()
    finally:
        pendurado.close()


def test_cliente_que_desconecta_vira_aviso_no_log(cliente: Cliente,
                                                 capsys: pytest.CaptureFixture[str],
                                                 caplog: pytest.LogCaptureFixture) -> None:
    # Meia requisição e fecha: o servidor responde num socket já fechado.
    with caplog.at_level(logging.WARNING, logger="mercadofacil.api"):
        with socket.create_connection(("127.0.0.1", cliente.porta), timeout=5) as s:
            s.sendall(b"GET /resumo HTTP/1.1\r\nHost: x\r\n")
        for _ in range(50):  # espera a thread do servidor registrar, sem sleep fixo
            if "desconectou" in caplog.text:
                break
            threading.Event().wait(0.05)
    capturado = capsys.readouterr()
    assert "Traceback" not in capturado.err and "Exception occurred" not in capturado.err


def test_cinquenta_requisicoes_paralelas_corretas(cliente: Cliente) -> None:
    caminhos = ["/health", "/receita-por-categoria", "/top-categorias", "/resumo",
                "/receita-por-categoria/livros"] * 10
    esperado = {c: cliente.pedir("GET", c) for c in set(caminhos)}
    with ThreadPoolExecutor(max_workers=50) as grupo:
        respostas = list(grupo.map(lambda c: cliente.pedir("GET", c), caminhos))
    for caminho, (status, _, corpo) in zip(caminhos, respostas):
        assert (status, corpo) == (esperado[caminho][0], esperado[caminho][2])


def test_fila_de_conexoes_comporta_clientes_simultaneos() -> None:
    # Com a fila padrão do socketserver (5), 50 clientes simultâneos levaram
    # 2,3 s (retransmissão do SYN); com 128, 0,07 s.
    assert api._Servidor.request_queue_size >= 50


# ------------------------------------------------------------------ só consulta e log
def _retrato(pasta: Path) -> dict[str, tuple[str, int]]:
    return {p.name: (hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_mtime_ns)
            for p in sorted(pasta.iterdir())}


def test_diretorio_de_entrada_fica_intacto(entrada: Path) -> None:
    antes = _retrato(entrada)
    c = Cliente(api.carregar(entrada))
    try:
        for metodo, caminho in [("GET", "/health"), ("GET", "/resumo"), ("POST", "/resumo"),
                                ("DELETE", "/receita-por-categoria/livros"), ("GET", "/x")]:
            c.pedir(metodo, caminho)
    finally:
        c.encerrar()
    assert _retrato(entrada) == antes


def test_log_de_acesso_vai_para_o_logger_e_nao_para_o_stdout(
        cliente: Cliente, capsys: pytest.CaptureFixture[str],
        caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO, logger="mercadofacil.api"):
        cliente.pedir("GET", "/health")
    assert capsys.readouterr().out == ""
    assert any('"GET /health HTTP/1.1" 200' in r.getMessage() for r in caplog.records)


# ------------------------------------------------------------------ carga
@pytest.mark.parametrize("arquivo", [api.ARQUIVO_RECEITA, api.ARQUIVO_TOP,
                                     api.ARQUIVO_PAINEL, api.ARQUIVO_RESUMO])
def test_arquivo_faltando_falha_na_carga(entrada: Path, arquivo: str) -> None:
    (entrada / arquivo).unlink()
    with pytest.raises(FileNotFoundError, match=arquivo):
        api.carregar(entrada)


@pytest.mark.parametrize(("arquivo", "conteudo"), [
    (api.ARQUIVO_RECEITA, "category,receita\nlivros,1.00\n"),        # cabeçalho errado
    (api.ARQUIVO_RECEITA, "category,revenue\nlivros,1.5\n"),         # sem 2 casas
    (api.ARQUIVO_RECEITA, "category,revenue\nlivros,1e3\n"),
    (api.ARQUIVO_RECEITA, "category,revenue\n,1.00\n"),              # categoria vazia
    (api.ARQUIVO_RECEITA, "category,revenue\nlivros,1.00,x\n"),      # coluna a mais
    (api.ARQUIVO_RECEITA, "category,revenue\nlivros\n"),             # coluna a menos
    (api.ARQUIVO_TOP, "category,revenue,rank\nlivros,1.00,0\n"),     # rank 0
    (api.ARQUIVO_TOP, "category,revenue,rank\nlivros,1.00,1.0\n"),   # rank não inteiro
    (api.ARQUIVO_PAINEL, "category,revenue,rank,pct_share\na,1.00,1,50\n"),  # pct sem casas
    (api.ARQUIVO_PAINEL, "category,revenue,rank,pct_share\na,1.00,1,1.00\nb,1.00,1,1.00\n"),
    (api.ARQUIVO_RESUMO, "[1, 2]"),                                  # não é objeto
    (api.ARQUIVO_RESUMO, '{"a": NaN}'),                              # NaN
    (api.ARQUIVO_RESUMO, "{"),                                       # JSON quebrado
])
def test_arquivo_malformado_falha_na_carga(entrada: Path, arquivo: str, conteudo: str) -> None:
    (entrada / arquivo).write_text(conteudo, encoding="utf-8")
    with pytest.raises(api.ArquivoInvalido, match=arquivo):
        api.carregar(entrada)


def test_entrada_que_nao_e_diretorio(entrada: Path) -> None:
    with pytest.raises(NotADirectoryError):
        api.carregar(entrada / api.ARQUIVO_RESUMO)


def test_bom_no_csv_e_aceito(entrada: Path) -> None:
    arquivo = entrada / api.ARQUIVO_RECEITA
    arquivo.write_bytes(b"\xef\xbb\xbf" + arquivo.read_bytes())
    assert api.resolver(api.carregar(entrada), "GET", "/receita-por-categoria").status == 200


REPETIDAS = ("category,revenue\nlivros,1.10\nmoda,-0.00\nlivros,2.25\nx,-0.00\n"
             "livros,0.05\nx,-0.00\n")


def test_receita_repetida_e_somada_como_no_dw(entrada: Path,
                                             caplog: pytest.LogCaptureFixture) -> None:
    (entrada / api.ARQUIVO_RECEITA).write_text(REPETIDAS, encoding="utf-8")
    with caplog.at_level(logging.WARNING, logger="mercadofacil.api"):
        dados = api.carregar(entrada)
    corpo = json.loads(api.resolver(dados, "GET", "/receita-por-categoria").corpo)
    # -0.00 lido (moda) ou somado (x) vira 0.00, como no dw.
    assert corpo == [{"category": "livros", "revenue": "3.40"},
                     {"category": "moda", "revenue": "0.00"},
                     {"category": "x", "revenue": "0.00"}]
    assert "'livros' em 3 linhas; receitas somadas (3.40)" in caplog.text


def test_receita_da_api_e_a_que_o_dw_usa_para_ranquear(entrada: Path) -> None:
    # Coerência entre estágios: o mesmo arquivo, a mesma receita por categoria.
    from mercadofacil.estagios import dw

    (entrada / api.ARQUIVO_RECEITA).write_text(REPETIDAS, encoding="utf-8")
    linhas = list(csv.reader(REPETIDAS.splitlines()))
    do_dw = {r.category: r.revenue for r in dw.carregar(linhas)}
    da_api = {item["category"]: item["revenue"] for item in json.loads(
        api.resolver(api.carregar(entrada), "GET", "/receita-por-categoria").corpo)}
    assert da_api == do_dw


def test_painel_repetido_fica_o_de_menor_rank(entrada: Path) -> None:
    (entrada / api.ARQUIVO_PAINEL).write_text(
        "category,revenue,rank,pct_share\na,1.00,3,10.00\nb,2.00,2,20.00\na,9.00,1,70.00\n",
        encoding="utf-8")
    corpo = json.loads(api.resolver(api.carregar(entrada), "GET", "/top-categorias").corpo)
    assert [(i["category"], i["rank"], i["revenue"]) for i in corpo] == [
        ("a", 1, "9.00"), ("b", 2, "2.00")]


def test_painel_divergente_do_top_so_avisa(entrada: Path,
                                           caplog: pytest.LogCaptureFixture) -> None:
    (entrada / api.ARQUIVO_TOP).write_text(
        "category,revenue,rank\neletrônicos,1.00,1\nlivros,250.50,2\na/b,10.10,3\n",
        encoding="utf-8")
    with caplog.at_level(logging.WARNING, logger="mercadofacil.api"):
        dados = api.carregar(entrada)
    assert dados.fixas[api.ROTA_TOP].status == 200
    assert "diverge" in caplog.text and "eletrônicos" in caplog.text


def test_painel_com_menos_linhas_que_o_top_nao_avisa(entrada: Path,
                                                     caplog: pytest.LogCaptureFixture) -> None:
    # O viz descarta categorias repetidas: o painel pode ter menos linhas.
    (entrada / api.ARQUIVO_PAINEL).write_text(
        "category,revenue,rank,pct_share\neletrônicos,12345678901234567.89,1,100.00\n",
        encoding="utf-8")
    with caplog.at_level(logging.WARNING, logger="mercadofacil.api"):
        api.carregar(entrada)
    assert "diverge" not in caplog.text


def test_modulo_nao_importa_pandas_nem_spark() -> None:
    # A API tem 30 s para ficar pronta; importar pandas/pyspark custaria segundos.
    import subprocess
    import sys

    codigo = ("import sys, mercadofacil.estagios.api; "
              "m = [n for n in ('pandas', 'pyspark', 'sklearn') if n in sys.modules]; "
              "print(m); sys.exit(1 if m else 0)")
    raiz = Path(__file__).resolve().parents[1] / "src"
    r = subprocess.run([sys.executable, "-c", codigo], capture_output=True, text=True,
                       env={"PYTHONPATH": str(raiz), "PATH": "/usr/bin:/bin"})
    assert r.returncode == 0, r.stdout + r.stderr


def test_falha_do_laco_vai_para_o_log_com_a_causa(
        entrada: Path, monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture) -> None:
    def quebra(self: object, poll_interval: float = 0.5) -> None:
        raise OSError("falha simulada no laço")

    monkeypatch.setattr(api._Servidor, "serve_forever", quebra)
    with caplog.at_level(logging.ERROR, logger="mercadofacil.api"):
        with pytest.raises(RuntimeError, match="sem pedido de encerramento") as erro_laco:
            api.executar(entrada, 0)  # na thread principal: instala os sinais
    assert isinstance(erro_laco.value.__cause__, OSError)
    assert "o laço do servidor falhou" in caplog.text and "falha simulada" in caplog.text
    assert "Exception in thread" not in capsys.readouterr().err


# ------------------------------------------------------------------ CLI: porta
@pytest.mark.parametrize("porta", ["-1", "65536", "70000", "abc", "80.5"])
def test_porta_invalida_e_uso_invalido(porta: str, tmp_path: Path) -> None:
    assert cli.main(["api", "--input", str(tmp_path), "--port", porta]) == 2


# ------------------------------------------------------------------ arquivos reais
@pytest.fixture(scope="module")
def entrada_real(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Os 4 arquivos gerados pelos estágios de verdade sobre a amostra."""
    pasta = tmp_path_factory.mktemp("real")
    passos = [("sql", AMOSTRA, api.ARQUIVO_RECEITA),
              ("dw", pasta / api.ARQUIVO_RECEITA, api.ARQUIVO_TOP),
              ("viz", pasta / api.ARQUIVO_TOP, api.ARQUIVO_PAINEL),
              ("pipeline", AMOSTRA, api.ARQUIVO_RESUMO)]
    for estagio, origem, nome in passos:
        assert cli.main([estagio, "--input", str(origem), "--output", str(pasta / nome)]) == 0
    return pasta


def test_arquivos_reais_sao_servidos_como_estao(entrada_real: Path) -> None:
    c = Cliente(api.carregar(entrada_real))
    try:
        with (entrada_real / api.ARQUIVO_RECEITA).open(encoding="utf-8") as f:
            linhas = list(csv.reader(f))[1:]
        assert c.json("/receita-por-categoria") == (
            200, [{"category": a, "revenue": b} for a, b in sorted(linhas)])
        status, _, corpo = c.pedir("GET", "/resumo")
        assert status == 200 and corpo == (entrada_real / api.ARQUIVO_RESUMO).read_bytes()
        status, painel = c.json("/top-categorias")
        assert status == 200 and [i["rank"] for i in painel] == list(range(1, len(painel) + 1))
        assert c.json("/receita-por-categoria/" + quote(painel[0]["category"]))[0] == 200
    finally:
        c.encerrar()


def test_arquivos_a_mao_tem_o_formato_dos_reais(entrada_real: Path, entrada: Path) -> None:
    # Mesmo cabeçalho (primeira linha, byte a byte) e o resumo com o mesmo
    # formato de texto (indentação e quebra de linha do escrever_json).
    for nome in (api.ARQUIVO_RECEITA, api.ARQUIVO_TOP, api.ARQUIVO_PAINEL):
        real = (entrada_real / nome).read_bytes().split(b"\n")[0]
        assert (entrada / nome).read_bytes().split(b"\n")[0] == real, nome
    real = (entrada_real / api.ARQUIVO_RESUMO).read_text(encoding="utf-8")
    assert real == serializar_json(json.loads(real))
