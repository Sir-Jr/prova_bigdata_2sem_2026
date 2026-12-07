"""Estágio ``api``: serviço HTTP local, somente leitura, sobre as saídas.

Uso::

    ./run.sh api --input <diretório> [--port <porta>]

- entrada: diretório com ``revenue_by_category.csv``, ``top_categories.csv``,
  ``dashboard_dataset.csv`` e ``pipeline_summary.json``;
- sem ``--output``: escuta em ``0.0.0.0:<porta>`` em primeiro plano até
  receber SIGTERM ou Ctrl+C (código 0 nos dois casos).

Fluxo::

    4 arquivos ─ carregar e validar (falha → código 1, porta nunca aberta)
               ─ respostas pré-serializadas em bytes (imutáveis)
               ─ ThreadingHTTPServer: uma thread por conexão, sem lock

Só a biblioteca padrão (o ``requirements.txt`` não tem framework web). O que
um framework faria e aqui é feito à mão: roteamento, decodificação do
caminho, corpo JSON nos erros, 405 para qualquer método e sinais. Contrato e
exemplos em ``docs/api.md``; decisões em ``docs/DECISOES.md``.
"""

from __future__ import annotations

import csv
import json
import logging
import re
import signal
import socketserver
import sys
import threading
import time
from dataclasses import dataclass, field
from decimal import Decimal
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from mercadofacil.saida import serializar_json

log = logging.getLogger("mercadofacil.api")

HOST_PADRAO = "0.0.0.0"
CODIFICACAO = "utf-8-sig"

ARQUIVO_RECEITA = "revenue_by_category.csv"
ARQUIVO_TOP = "top_categories.csv"
ARQUIVO_PAINEL = "dashboard_dataset.csv"
ARQUIVO_RESUMO = "pipeline_summary.json"

CABECALHO_RECEITA = ["category", "revenue"]
CABECALHO_TOP = ["category", "revenue", "rank"]
CABECALHO_PAINEL = ["category", "revenue", "rank", "pct_share"]

# Uma conexão que não completa a requisição prende a sua thread até aqui.
# Fica bem acima dos 2 s do teste de concorrência: um servidor sequencial
# ficaria preso por 10 s e o teste o detecta.
TIMEOUT_CONEXAO = 10.0

METODOS_PERMITIDOS = ("GET", "HEAD")
ALLOW = ", ".join(METODOS_PERMITIDOS)
TIPO_CONTEUDO = "application/json; charset=utf-8"

ROTA_HEALTH = "/health"
ROTA_RECEITA = "/receita-por-categoria"
ROTA_TOP = "/top-categorias"
ROTA_RESUMO = "/resumo"
PREFIXO_CATEGORIA = ROTA_RECEITA + "/"

_DUAS_CASAS = re.compile(r"-?\d+\.\d{2}")
_RANK = re.compile(r"[1-9]\d*")


class ArquivoInvalido(ValueError):
    """Um dos 4 arquivos de entrada está fora do formato esperado."""


# ------------------------------------------------------------------ carga
def _ler_csv(arquivo: Path, cabecalho: list[str]) -> list[dict[str, str]]:
    """Linhas do CSV, com o cabeçalho exato e todas as colunas preenchidas."""
    if not arquivo.is_file():
        raise FileNotFoundError(f"{arquivo.name} não encontrado em {arquivo.parent}")
    with arquivo.open(encoding=CODIFICACAO, newline="") as fonte:
        leitor = csv.DictReader(fonte)
        if leitor.fieldnames != cabecalho:
            raise ArquivoInvalido(
                f"{arquivo.name}: cabeçalho {leitor.fieldnames} (esperado {cabecalho})"
            )
        linhas = []
        for numero, linha in enumerate(leitor, start=2):
            if None in linha or any(v is None for v in linha.values()):
                raise ArquivoInvalido(f"{arquivo.name}, linha {numero}: nº de colunas errado")
            if not linha["category"]:
                raise ArquivoInvalido(f"{arquivo.name}, linha {numero}: category vazia")
            for coluna in ("revenue", "pct_share"):
                if coluna in linha and not _DUAS_CASAS.fullmatch(linha[coluna]):
                    raise ArquivoInvalido(
                        f"{arquivo.name}, linha {numero}: {coluna} sem 2 casas: "
                        f"{linha[coluna]!r}"
                    )
            if "rank" in linha and not _RANK.fullmatch(linha["rank"]):
                raise ArquivoInvalido(
                    f"{arquivo.name}, linha {numero}: rank não é inteiro ≥ 1: {linha['rank']!r}"
                )
            linhas.append(linha)
        return linhas


def carregar_receitas(arquivo: Path) -> dict[str, str]:
    """``{category: revenue}`` como texto, com as categorias repetidas somadas.

    Mesma regra do ``dw``, que lê o mesmo arquivo: a receita é aditiva, e duas
    linhas da mesma categoria são somas parciais. Assim, a receita mostrada
    aqui é a que o ``dw`` usou para ranquear. A soma é exata (``Decimal``).
    Como no ``dw``, ``-0.00`` (lido ou somado) vira ``0.00``; fora isso, uma
    categoria sem repetição mantém o texto exato do arquivo.
    """
    linhas_por_categoria: dict[str, list[str]] = {}
    for linha in _ler_csv(arquivo, CABECALHO_RECEITA):
        linhas_por_categoria.setdefault(linha["category"], []).append(linha["revenue"])

    receitas: dict[str, str] = {}
    for categoria, valores in linhas_por_categoria.items():
        texto = valores[0] if len(valores) == 1 else f"{sum(Decimal(v) for v in valores):.2f}"
        receitas[categoria] = "0.00" if texto == "-0.00" else texto
        if len(valores) > 1:
            log.warning("%s: categoria %r em %d linhas; receitas somadas (%s), como no dw",
                        arquivo.name, categoria, len(valores), receitas[categoria])
    return receitas


def _por_rank(linhas: list[dict[str, str]], arquivo: Path) -> list[dict[str, str]]:
    """Ordena por rank; rank repetido deixa a ordem ambígua e é erro."""
    ranks = [int(linha["rank"]) for linha in linhas]
    if len(set(ranks)) != len(ranks):
        raise ArquivoInvalido(f"{arquivo.name}: rank repetido: {sorted(ranks)}")
    return sorted(linhas, key=lambda linha: int(linha["rank"]))


def carregar_top(arquivo: Path) -> list[dict[str, str]]:
    """``top_categories.csv``: só validado (nenhuma rota o serve)."""
    return _por_rank(_ler_csv(arquivo, CABECALHO_TOP), arquivo)


def carregar_painel(arquivo: Path) -> list[dict[str, Any]]:
    """Linhas do ``dashboard_dataset.csv`` por rank, com ``rank`` inteiro.

    Categoria repetida: fica a de menor rank, como no estágio ``viz``.
    """
    vistas: set[str] = set()
    painel: list[dict[str, Any]] = []
    for linha in _por_rank(_ler_csv(arquivo, CABECALHO_PAINEL), arquivo):
        if linha["category"] in vistas:
            log.warning("%s: categoria %r repetida; fica a de menor rank",
                        arquivo.name, linha["category"])
            continue
        vistas.add(linha["category"])
        painel.append({**linha, "rank": int(linha["rank"])})
    return painel


def carregar_resumo(arquivo: Path) -> dict[str, Any]:
    """O objeto de ``pipeline_summary.json`` (NaN e afins são recusados)."""
    if not arquivo.is_file():
        raise FileNotFoundError(f"{arquivo.name} não encontrado em {arquivo.parent}")
    try:
        with arquivo.open(encoding=CODIFICACAO) as fonte:
            resumo = json.load(fonte)
        serializar_json(resumo)  # allow_nan=False: NaN/Infinity viram erro aqui
    except ValueError as erro:
        raise ArquivoInvalido(f"{arquivo.name}: JSON inválido: {erro}") from erro
    if not isinstance(resumo, dict):
        raise ArquivoInvalido(f"{arquivo.name}: não contém um objeto JSON")
    return resumo


def conferir_coerencia(top: list[dict[str, str]], painel: list[dict[str, Any]]) -> int:
    """Avisa (sem falhar) quando o painel não bate com o ``top_categories.csv``.

    Cada linha do painel precisa existir no top com o mesmo rank e a mesma
    revenue. O contrário não vale: o ``viz`` descarta categorias repetidas,
    então o painel pode ter menos linhas. Devolve o nº de divergências.
    """
    do_top = {(linha["category"], int(linha["rank"]), linha["revenue"]) for linha in top}
    divergentes = [p["category"] for p in painel
                   if (p["category"], p["rank"], p["revenue"]) not in do_top]
    if divergentes:
        log.warning(
            "%s diverge de %s em %d linhas (%s): os arquivos podem vir de execuções "
            "diferentes", ARQUIVO_PAINEL, ARQUIVO_TOP, len(divergentes),
            ", ".join(divergentes),
        )
    return len(divergentes)


# --------------------------------------------------------------- respostas
@dataclass(frozen=True)
class Resposta:
    """Status, corpo JSON já serializado e cabeçalhos extras."""

    status: int
    corpo: bytes
    cabecalhos: tuple[tuple[str, str], ...] = ()


def _json(status: int, dados: Any, *cabecalhos: tuple[str, str]) -> Resposta:
    return Resposta(status, serializar_json(dados).encode("utf-8"), cabecalhos)


def erro(status: int, mensagem: str, *cabecalhos: tuple[str, str]) -> Resposta:
    """Resposta de erro do contrato: ``{"erro": "<mensagem>"}``."""
    return _json(status, {"erro": mensagem}, *cabecalhos)


@dataclass(frozen=True)
class Dados:
    """Respostas prontas, montadas uma vez na carga e só lidas depois."""

    fixas: dict[str, Resposta]
    por_categoria: dict[str, Resposta] = field(default_factory=dict)


def carregar(entrada: Path) -> Dados:
    """Lê e valida os 4 arquivos e pré-serializa as respostas."""
    if not entrada.is_dir():
        raise NotADirectoryError(f"o estágio api espera um diretório: {entrada}")
    receitas = carregar_receitas(entrada / ARQUIVO_RECEITA)
    top = carregar_top(entrada / ARQUIVO_TOP)
    painel = carregar_painel(entrada / ARQUIVO_PAINEL)
    resumo = carregar_resumo(entrada / ARQUIVO_RESUMO)
    conferir_coerencia(top, painel)

    # sorted() compara code points; a ordem de bytes UTF-8 do ORDER BY do
    # Spark é a mesma (propriedade do UTF-8), então coincide com a do sql.
    lista = [{"category": c, "revenue": receitas[c]} for c in sorted(receitas)]
    log.info("carregados: %d categorias com receita, %d no painel, %d no top",
             len(lista), len(painel), len(top))
    return Dados(
        fixas={
            ROTA_HEALTH: _json(200, {"status": "ok"}),
            ROTA_RECEITA: _json(200, lista),
            ROTA_TOP: _json(200, painel),
            ROTA_RESUMO: _json(200, resumo),
        },
        por_categoria={item["category"]: _json(200, item) for item in lista},
    )


def resolver(dados: Dados, metodo: str, alvo: str) -> Resposta:
    """Decide a resposta: 404 do caminho antes de 405 do método.

    Caminhos exatos (``/health/`` é 404); query string ignorada; a categoria
    é o único segmento depois do prefixo, decodificado de percent-encoding
    em UTF-8 estrito (bytes inválidos → 400) e comparado sem normalizar.
    """
    # O alvo de uma requisição é um caminho, com query opcional: corta no "?".
    # (O urlsplit leria "//x/y" como host "x" e caminho "/y".)
    caminho = alvo.partition("?")[0]
    categoria: str | None = None
    if caminho in dados.fixas:
        pass
    elif caminho.startswith(PREFIXO_CATEGORIA) and "/" not in caminho[len(PREFIXO_CATEGORIA):]:
        try:
            categoria = unquote(caminho[len(PREFIXO_CATEGORIA):], errors="strict")
        except UnicodeDecodeError:
            return erro(400, "categoria com percent-encoding que não é UTF-8 válido")
    else:
        return erro(404, f"caminho inexistente: {caminho}")

    if metodo not in METODOS_PERMITIDOS:
        return erro(405, f"método {metodo} não permitido; use GET ou HEAD", ("Allow", ALLOW))
    if categoria is None:
        return dados.fixas[caminho]
    if categoria in dados.por_categoria:
        return dados.por_categoria[categoria]
    return erro(404, f"categoria não encontrada: {categoria}")


# ------------------------------------------------------------------ HTTP
_MENSAGENS_ERRO = {
    400: "requisição inválida",
    408: "tempo esgotado esperando a requisição",
    414: "caminho longo demais",
    431: "cabeçalhos grandes demais",
    501: "método não suportado",
    505: "versão do HTTP não suportada",
}


class _Handler(BaseHTTPRequestHandler):
    """Atende qualquer método pelo mesmo caminho (``resolver``)."""

    server: "_Servidor"
    server_version = "MercadoFacil-API"
    sys_version = ""
    timeout = TIMEOUT_CONEXAO

    def __getattr__(self, nome: str) -> Any:
        # O BaseHTTPRequestHandler procura do_<MÉTODO>; sem ele, responderia
        # 501 em HTML. Qualquer método cai no _atender e recebe 404 ou 405.
        if nome.startswith("do_"):
            return self._atender
        raise AttributeError(nome)

    def _atender(self) -> None:
        try:
            resposta = resolver(self.server.dados, self.command, self.path)
        except Exception:  # noqa: BLE001 — vira 500 em JSON, com traceback no log
            log.exception("erro ao atender %s %s", self.command, self.path)
            resposta = erro(500, "erro interno")
        self._enviar(resposta)

    def _enviar(self, resposta: Resposta) -> None:
        self.send_response(resposta.status)
        self.send_header("Content-Type", TIPO_CONTEUDO)
        self.send_header("Content-Length", str(len(resposta.corpo)))
        for nome, valor in resposta.cabecalhos:
            self.send_header(nome, valor)
        self.end_headers()
        # HEAD: mesmos cabeçalhos (inclusive o Content-Length), sem corpo.
        if self.command != "HEAD":
            self.wfile.write(resposta.corpo)

    def send_error(self, code: int, message: str | None = None,
                   explain: str | None = None) -> None:
        """Erros do próprio http.server (400, 414, 431...) em JSON, não HTML."""
        self.log_error("%d %s", code, message or "")
        self.close_connection = True
        mensagem = _MENSAGENS_ERRO.get(code) or HTTPStatus(code).phrase.lower()
        self._enviar(erro(code, mensagem, ("Connection", "close")))

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        log.info("%s %s", self.address_string(), format % args)

    def log_error(self, format: str, *args: Any) -> None:  # noqa: A002
        log.warning("%s %s", self.address_string(), format % args)


class _Servidor(ThreadingHTTPServer):
    """Uma thread por conexão; as threads não seguram o encerramento."""

    daemon_threads = True
    # Fila de conexões aceitas pelo kernel antes do accept(). O padrão do
    # socketserver é 5: com dezenas de clientes simultâneos, o excesso é
    # recusado e o cliente só tenta de novo ~1 s depois (medido no teste de
    # 50 requisições paralelas: 2,3 s com 5).
    request_queue_size = 128

    def __init__(self, endereco: tuple[str, int], dados: Dados) -> None:
        self.dados = dados
        super().__init__(endereco, _Handler)

    def handle_error(self, request: Any, client_address: tuple[str, int]) -> None:
        """Erros fora do handler vão para o logger (o padrão imprime no stderr).

        Cliente que desconecta antes de receber a resposta (BrokenPipe,
        ConnectionReset) é normal num serviço: vira um aviso de uma linha.
        """
        excecao = sys.exc_info()[1]
        if isinstance(excecao, ConnectionError):
            log.warning("%s desconectou antes da resposta (%s)",
                        client_address[0], type(excecao).__name__)
        else:
            log.exception("erro na conexão de %s", client_address[0])

    def server_bind(self) -> None:
        # O HTTPServer chama socket.getfqdn(), que consulta o DNS; sem rede,
        # isso pode demorar. O nome do servidor não é usado em nenhuma resposta.
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


def criar_servidor(dados: Dados, porta: int, host: str = HOST_PADRAO) -> _Servidor:
    """Abre a porta (já aceita conexões na fila) sem começar a atender."""
    try:
        return _Servidor((host, porta), dados)
    except OSError as erro_porta:
        raise OSError(
            erro_porta.errno, f"não foi possível escutar em {host}:{porta}: {erro_porta.strerror}"
        ) from erro_porta


# ------------------------------------------------------------------ estágio
def executar(entrada: Path, porta: int) -> None:
    """Ponto de entrada do estágio (chamado pela CLI, na thread principal).

    O ``serve_forever`` roda numa thread própria e a principal só espera um
    ``Event``. O handler de sinal (que o Python sempre roda na principal)
    apenas marca o evento: chamar ``shutdown()`` dentro dele travaria,
    porque o ``shutdown()`` espera o laço do ``serve_forever`` terminar.
    """
    inicio = time.perf_counter()
    dados = carregar(entrada)
    servidor = criar_servidor(dados, porta)

    parar = threading.Event()
    recebido: list[str] = []

    def ao_sinal(numero: int, _quadro: Any) -> None:
        recebido.append(signal.Signals(numero).name)
        parar.set()

    # Explícito também para o SIGTERM: no container, o Python é o PID 1
    # (run.sh faz exec), e o PID 1 ignora o SIGTERM sem um handler.
    anteriores = {s: signal.signal(s, ao_sinal) for s in (signal.SIGTERM, signal.SIGINT)}
    falhas: list[BaseException] = []

    def atender() -> None:
        # Uma exceção no laço iria para o threading.excepthook, que imprime no
        # stderr sem passar pelo logger; aqui ela é registrada e repassada.
        try:
            servidor.serve_forever()
        except BaseException as falha:  # noqa: BLE001
            log.exception("o laço do servidor falhou")
            falhas.append(falha)

    laco = threading.Thread(target=atender, name="api-laco", daemon=True)
    try:
        laco.start()
        log.info("API pronta em http://%s:%d (carga e abertura em %.2f s)",
                 servidor.server_name, servidor.server_port, time.perf_counter() - inicio)
        while not parar.wait(timeout=1.0):
            if not laco.is_alive():
                raise RuntimeError(
                    "o laço do servidor terminou sem pedido de encerramento"
                ) from (falhas[0] if falhas else None)
    finally:
        for sinal, anterior in anteriores.items():
            signal.signal(sinal, anterior)
        if laco.is_alive():
            servidor.shutdown()
        servidor.server_close()
    log.info("API encerrada (%s)", ", ".join(recebido) or "sem sinal")
