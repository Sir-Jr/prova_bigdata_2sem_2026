"""Job de ETL da nuvem (aws-lab/job/etl_mercadofacil.py): regras da silver,
quarentena com motivo, invariante, gold e equivalência com o estágio sql.

Roda na imagem da prova (Spark 3.5.1) e na imagem com Spark 3.3 do Glue 4.0
(aws-lab/scripts/imagem_spark33): os mesmos testes, as duas versões.
"""

from __future__ import annotations

import importlib.util
import json
import math
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

RAIZ = Path(__file__).resolve().parents[1]
JOB = RAIZ / "aws-lab" / "job" / "etl_mercadofacil.py"
SUJAR = RAIZ / "aws-lab" / "scripts" / "sujar_dados.py"
GERADOR = RAIZ / "gerar_dados.py"
BASE_SUJA = Path(__file__).resolve().parent / "dados" / "etl_sujo" / "events.jsonl"


def _carregar(caminho: Path, nome: str) -> Any:
    spec = importlib.util.spec_from_file_location(nome, caminho)
    assert spec and spec.loader
    modulo = importlib.util.module_from_spec(spec)
    sys.modules[nome] = modulo
    spec.loader.exec_module(modulo)
    return modulo


etl = _carregar(JOB, "etl_mercadofacil")

ESQUEMA_PRODUTOS = pa.schema([("product_id", pa.int64()), ("category", pa.string()),
                              ("brand", pa.string()), ("price", pa.float64()),
                              ("title", pa.string())])

# (product_id, category, price) → motivo esperado (None = silver). A ordem
# importa: o 2000 repetido no fim é a segunda ocorrência.
PRODUTOS_SUJOS = [
    ((2000, "livros", 10.0), None),
    ((2001, "moda", 20.0), None),
    ((2002, "", 5.0), "CATEGORIA_AUSENTE"),
    ((2003, None, 5.0), "CATEGORIA_AUSENTE"),
    ((None, "moda", 5.0), "PRODUCT_ID_AUSENTE"),
    ((2004, "eletronicos", -1.0), "PRECO_NEGATIVO"),
    ((2005, "eletronicos", 1.234), "PRECO_MAIS_DE_2_CASAS"),
    ((2006, "eletronicos", math.nan), "PRECO_INVALIDO"),
    ((2007, "eletronicos", None), "PRECO_AUSENTE"),
    ((2000, "moda", 10.0), "PRODUCT_ID_DUPLICADO"),
    ((2008, "eletronicos", 0.0), None),
]


def gravar_produtos(caminho: Path, linhas: list[tuple[Any, Any, Any]]) -> None:
    tabela = pa.Table.from_pylist(
        [{"product_id": i, "category": c, "brand": "marca", "price": p, "title": "t"}
         for i, c, p in linhas], schema=ESQUEMA_PRODUTOS)
    pq.write_table(tabela, caminho)


def rodar_job(raw: Path, saida: Path, *extra: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, str(JOB), "--raw", str(raw), "--saida",
                           str(saida), *extra], capture_output=True, text=True, timeout=600)


def ler(caminho: Path) -> list[dict[str, Any]]:
    return pq.read_table(caminho).to_pylist()


def metricas(saida: Path) -> dict[str, Any]:
    (arquivo,) = [a for a in (saida / "_metricas").iterdir() if a.name.startswith("part-")]
    return json.loads(arquivo.read_text(encoding="utf-8"))


def _texto(linha: dict[str, Any]) -> dict[str, Any]:
    """Decimais como texto e partição como str, para comparar sem ambiguidade."""
    return {k: (f"{v}" if isinstance(v, Decimal) else v) for k, v in linha.items()}


# ===================================================================== sem Spark
class TestLeituraExata:
    """O texto de cada número chega como está no arquivo (o from_json não serve)."""

    @pytest.mark.parametrize("literal, tipo, texto", [
        ("12.50", etl.NUMERO_FLOAT, "12.50"),
        ("1e2", etl.NUMERO_FLOAT, "1e2"),
        ("1704067200.0", etl.NUMERO_FLOAT, "1704067200.0"),
        ("12345678901234567890", etl.NUMERO_INT, "12345678901234567890"),
        ('"12.50"', etl.TEXTO, "12.50"),
        ("true", etl.BOOLEANO, True),
        ("null", etl.NULO, None),
        ("[1]", etl.OUTRO, ["1"]),  # dentro da lista, o número também vem como texto
    ])
    def test_tipo_e_texto(self, literal: str, tipo: str, texto: Any) -> None:
        objeto = etl.ler_objeto_json('{"x": ' + literal + "}")
        assert etl.tipo_de(objeto, "x") == (tipo, texto)

    def test_campo_ausente(self) -> None:
        assert etl.tipo_de(etl.ler_objeto_json("{}"), "x") == (etl.AUSENTE, None)

    @pytest.mark.parametrize("linha", ['{"x": NaN}', '{"x": Infinity}', "[1, 2]", '"a"',
                                       "nada", '{"x": 1', "", "{'x': 1}"])
    def test_nao_e_objeto_json(self, linha: str) -> None:
        assert etl.ler_objeto_json(linha) is None


class TestValidarPreco:
    @pytest.mark.parametrize("literal, esperado", [
        ("12.50", "12.50"), ("12.5", "12.50"), ("12.340", "12.34"), ("1e2", "100.00"),
        ("0", "0.00"), ("-0.0", "0.00"), ('"20.5"', "20.50"), ('" 7 "', "7.00"),
        ("9999999999.99", "9999999999.99"),
    ])
    def test_validos(self, literal: str, esperado: str) -> None:
        objeto = etl.ler_objeto_json('{"p": ' + literal + "}")
        assert etl.validar_preco(*etl.tipo_de(objeto, "p")) == (esperado, [])

    @pytest.mark.parametrize("literal, motivos", [
        ("-5.00", ["PRECO_NEGATIVO"]),
        ("12.345", ["PRECO_MAIS_DE_2_CASAS"]),
        ("-1.234", ["PRECO_NEGATIVO", "PRECO_MAIS_DE_2_CASAS"]),
        ('"abc"', ["PRECO_INVALIDO"]), ('"1_000"', ["PRECO_INVALIDO"]),
        ('"nan"', ["PRECO_INVALIDO"]), ("true", ["PRECO_INVALIDO"]),
        ("[1]", ["PRECO_INVALIDO"]), ("1e400", ["PRECO_INVALIDO"]),
        ("10000000000", ["PRECO_INVALIDO"]),  # não cabe em decimal(12, 2)
        ("null", ["PRECO_AUSENTE"]),
    ])
    def test_invalidos(self, literal: str, motivos: list[str]) -> None:
        objeto = etl.ler_objeto_json('{"p": ' + literal + "}")
        assert etl.validar_preco(*etl.tipo_de(objeto, "p")) == (None, motivos)


_REMOVER = object()  # marca um campo a tirar do evento


class TestValidarEvento:
    VALIDO = {"event_id": "e1", "user_id": 1, "product_id": 2000, "event_type": "purchase",
              "price": 10.0, "ts": 1704067200}

    def _evento(self, **campos: Any) -> dict[str, Any]:
        base = {**self.VALIDO, **campos}
        return etl.validar_evento(json.dumps({k: v for k, v in base.items()
                                              if v is not _REMOVER}))

    def test_valido_normalizado(self) -> None:
        r = self._evento(user_id="7", ts=1704067200.0)
        assert r["motivos"] == []
        assert (r["user_id"], r["ts"], r["price"], r["ano_mes"]) == (7, 1704067200, "10.00",
                                                                      "2024-01")

    def test_event_id_com_espacos_nao_e_padronizado(self) -> None:
        com_espaco = self._evento(event_id=" evt-1")
        assert com_espaco["motivos"] == [] and com_espaco["event_id"] == " evt-1"
        assert com_espaco["conteudo"] != self._evento(event_id="evt-1")["conteudo"]

    def test_bom_no_inicio(self) -> None:
        assert etl.validar_evento("﻿" + json.dumps(self.VALIDO))["motivos"] == []

    @pytest.mark.parametrize("ts, motivo", [
        (-1, "TS_INVALIDO"), (etl.TS_MAXIMO + 1, "TS_INVALIDO"), (10 ** 15, "TS_INVALIDO"),
        (1.5, "TS_INVALIDO"), ("ontem", "TS_INVALIDO"), (None, "TS_AUSENTE"),
    ])
    def test_ts_fora_do_dominio_nao_derruba_o_job(self, ts: Any, motivo: str) -> None:
        assert self._evento(ts=ts)["motivos"] == [motivo]

    def test_ts_maximo_ainda_tem_ano_mes(self) -> None:
        assert self._evento(ts=etl.TS_MAXIMO)["ano_mes"] == "9999-12"

    @pytest.mark.parametrize("event_id, motivo", [
        ("", "EVENT_ID_AUSENTE"), ("  ", "EVENT_ID_AUSENTE"), (None, "EVENT_ID_AUSENTE"),
        (5, "EVENT_ID_INVALIDO"), (True, "EVENT_ID_INVALIDO"),
    ])
    def test_event_id(self, event_id: Any, motivo: str) -> None:
        assert self._evento(event_id=event_id)["motivos"] == [motivo]

    @pytest.mark.parametrize("event_type, motivo", [
        ("PURCHASE", "EVENT_TYPE_FORA_DO_DOMINIO"), (" view", "EVENT_TYPE_FORA_DO_DOMINIO"),
        ("compra", "EVENT_TYPE_FORA_DO_DOMINIO"), (1, "EVENT_TYPE_FORA_DO_DOMINIO"),
        ("", "EVENT_TYPE_AUSENTE"), (None, "EVENT_TYPE_AUSENTE"),
    ])
    def test_event_type_sem_padronizar(self, event_type: Any, motivo: str) -> None:
        # Sem padronizar caixa nem espaços: o sql compara 'purchase' exato, e
        # "recuperar" um PURCHASE faria a gold contar uma compra que o sql não conta.
        assert self._evento(event_type=event_type)["motivos"] == [motivo]

    def test_varios_motivos_em_ordem_de_prioridade(self) -> None:
        r = self._evento(ts=_REMOVER, price="abc", user_id="x")
        assert r["motivos"] == ["USER_ID_INVALIDO", "PRECO_INVALIDO", "TS_AUSENTE"]

    def test_conteudo_igual_para_textos_equivalentes(self) -> None:
        # Retransmissão com outro texto (ordem das chaves, 30 × 30.00, "2000" × 2000).
        a = self._evento(price=30.0, product_id=2000)
        b = etl.validar_evento('{"ts": 1704067200, "price": 30, "event_type": "purchase", '
                               '"product_id": "2000", "user_id": 1, "event_id": "e1"}')
        assert a["conteudo"] == b["conteudo"]
        assert self._evento(price=30.01)["conteudo"] != a["conteudo"]


class TestValidarProduto:
    @pytest.mark.parametrize("args, esperado", [
        ((2000, "livros", 10.0), ("10.00", [])),
        ((2000, "livros", 0.0), ("0.00", [])),
        ((2000, "livros", 12), ("12.00", [])),
        ((2000, "livros", Decimal("12.50")), ("12.50", [])),
        ((None, None, None), (None, ["PRODUCT_ID_AUSENTE", "CATEGORIA_AUSENTE",
                                     "PRECO_AUSENTE"])),
        ((2000, "", math.inf), (None, ["CATEGORIA_AUSENTE", "PRECO_INVALIDO"])),
        ((2000, " ", 1.0), ("1.00", [])),  # mesma regra do sql: só nula ou "" fica fora
    ])
    def test_regras(self, args: tuple[Any, Any, Any], esperado: tuple[Any, list[str]]) -> None:
        r = etl.validar_produto(*args)
        assert (r["price"], r["motivos"]) == esperado


class TestParidadeComNormalizacao:
    """As mesmas entradas passam pelo job e pelo src/mercadofacil/normalizacao.py.

    O job é autocontido (não importa o pacote), então as regras existem em dois
    lugares. Aceitar e recusar têm de coincidir, exceto nas diferenças de
    **domínio** listadas aqui, que são intencionais (a silver é mais estrita).
    """

    INTEIROS = ["2000", '"2000"', '" 2000 "', '"+7"', "-3", "2000.0", "1e2", "0",
                '"2000.0"', '"2000.5"', "2000.5", "true", "false", '"abc"', '""', "[1]",
                "{}", '"1e2"', "9223372036854775807"]
    # Diferenças intencionais: fora do long (o Python aceitaria qualquer
    # tamanho), e número que não é inteiro no texto mas vira inteiro no float
    # (1.0000000000000001 == 1.0 em double; o job lê o texto exato).
    INTEIROS_SO_NA_NORMALIZACAO = ["9223372036854775808", "1e20", "1.0000000000000001"]

    PRECOS = ["10", "10.5", "10.50", '"10.5"', '" 10.5 "', "1e2", '"1e2"', "0", '".5"',
              '"5."', "true", '"abc"', '"1_000"', '"nan"', '"inf"', "[1]", '""']
    # Diferenças de domínio da silver: negativo, mais de 2 casas, fora de decimal(12, 2).
    PRECOS_SO_NA_NORMALIZACAO = ["-5", '"-5.00"', "12.345", '"0.001"', "1e10", "1e300"]

    @staticmethod
    def _normalizacao(funcao: Any, literal: str, *args: Any) -> Any:
        from mercadofacil.normalizacao import ValorInvalido

        try:
            return funcao(json.loads(literal), *args)
        except ValorInvalido:
            return "INVALIDO"

    @pytest.mark.parametrize("literal", INTEIROS + INTEIROS_SO_NA_NORMALIZACAO)
    def test_inteiro(self, literal: str) -> None:
        from mercadofacil.normalizacao import normalizar_inteiro

        esperado = self._normalizacao(normalizar_inteiro, literal, "x")
        objeto = etl.ler_objeto_json('{"x": ' + literal + "}")
        valor, motivo = etl.validar_inteiro(*etl.tipo_de(objeto, "x"), "AUSENTE", "INVALIDO")
        obtido = valor if motivo is None else "INVALIDO"
        if literal in self.INTEIROS_SO_NA_NORMALIZACAO:
            assert esperado != "INVALIDO" and obtido == "INVALIDO"
        else:
            assert obtido == esperado

    @pytest.mark.parametrize("literal", PRECOS + PRECOS_SO_NA_NORMALIZACAO)
    def test_preco(self, literal: str) -> None:
        from mercadofacil.normalizacao import normalizar_preco

        esperado = self._normalizacao(normalizar_preco, literal)
        objeto = etl.ler_objeto_json('{"p": ' + literal + "}")
        texto, motivos = etl.validar_preco(*etl.tipo_de(objeto, "p"))
        if literal in self.PRECOS_SO_NA_NORMALIZACAO:
            assert esperado != "INVALIDO" and motivos
        elif esperado == "INVALIDO":
            assert motivos == ["PRECO_INVALIDO"]
        else:
            assert motivos == [] and Decimal(texto) == Decimal(repr(esperado)).quantize(
                Decimal("0.01"))


def test_conferir_invariante() -> None:
    etl._conferir("events", 10, 7, 3, "teste")
    with pytest.raises(RuntimeError, match="invariante violado em events"):
        etl._conferir("events", 10, 7, 2, "teste")


def test_argumentos_extras_do_glue_sao_ignorados() -> None:
    args = etl._argumentos(["--JOB_NAME", "x", "--raw", "r", "--TempDir", "t", "--saida",
                            "s", "--enable-metrics", "true"])
    assert (args.raw, args.saida) == ("r", "s")


# ===================================================================== com Spark
@pytest.fixture(scope="module")
def suja(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Roda o job uma vez sobre a base suja versionada."""
    raw = tmp_path_factory.mktemp("raw_sujo")
    (raw / "events.jsonl").write_bytes(BASE_SUJA.read_bytes())
    gravar_produtos(raw / "products.parquet", [p for p, _ in PRODUTOS_SUJOS])
    saida = tmp_path_factory.mktemp("lake")
    r = rodar_job(raw, saida)
    assert r.returncode == 0, r.stderr[-3000:]
    return {"raw": raw, "saida": saida, "stderr": r.stderr, "metricas": metricas(saida)}


EVENTOS_POR_MOTIVO = {
    "JSON_INVALIDO": 3, "EVENT_ID_AUSENTE": 1, "EVENT_ID_INVALIDO": 1,
    "USER_ID_AUSENTE": 1, "USER_ID_INVALIDO": 1, "PRODUCT_ID_AUSENTE": 1,
    "PRODUCT_ID_INVALIDO": 1, "EVENT_TYPE_AUSENTE": 1, "EVENT_TYPE_FORA_DO_DOMINIO": 1,
    "PRECO_AUSENTE": 1, "PRECO_INVALIDO": 3, "PRECO_NEGATIVO": 1,
    "PRECO_MAIS_DE_2_CASAS": 1, "TS_AUSENTE": 1, "TS_INVALIDO": 1,
    "EVENT_ID_DUPLICADO": 2, "EVENT_ID_CONFLITANTE": 2,
}


class TestBaseSuja:
    def test_cobre_todos_os_motivos(self, suja: dict[str, Any]) -> None:
        m = suja["metricas"]
        assert set(m["events"]["por_motivo"]) == set(etl.MOTIVOS_EVENTOS)
        assert set(m["products"]["por_motivo"]) == set(etl.MOTIVOS_PRODUTOS)

    def test_contagens_e_invariante(self, suja: dict[str, Any]) -> None:
        m = suja["metricas"]
        assert m["events"] == {"registros_raw": 30, "linhas_vazias": 2, "silver": 7,
                               "quarentena": 23, "por_motivo": EVENTOS_POR_MOTIVO}
        esperado_produtos: dict[str, int] = {}
        for _, motivo in PRODUTOS_SUJOS:
            if motivo:
                esperado_produtos[motivo] = esperado_produtos.get(motivo, 0) + 1
        assert m["products"] == {"registros_raw": 11, "silver": 3, "quarentena": 8,
                                 "por_motivo": dict(sorted(esperado_produtos.items()))}

    def test_invariante_sobre_o_que_foi_gravado(self, suja: dict[str, Any]) -> None:
        saida = suja["saida"]
        quarentena = ler(saida / "quarentena")
        for base, m in suja["metricas"].items():
            if base == "gold":
                continue
            silver = len(ler(saida / "silver" / base))
            q = sum(1 for linha in quarentena if linha["base"] == base)
            assert m["registros_raw"] == silver + q

    def test_silver_de_eventos(self, suja: dict[str, Any]) -> None:
        silver = sorted((_texto(x) for x in ler(suja["saida"] / "silver" / "events")),
                        key=lambda x: x["event_id"])
        assert [(x["event_id"], x["user_id"], x["product_id"], x["price"], x["ts"],
                 str(x["ano_mes"])) for x in silver] == [
            ("evt-dup", 1, 2000, "30.00", 1704067400, "2024-01"),
            ("evt-ok-01", 1, 2000, "10.00", 1704067200, "2024-01"),
            ("evt-ok-02", 7, 2001, "20.50", 1704067260, "2024-01"),
            ("evt-ok-03", 2, 2001, "100.00", 1704067320, "2024-01"),
            ("evt-ok-04", 3, 2008, "0.00", 1706745600, "2024-02"),
            ("evt-ok-05", 4, 2000, "12.34", 1706745660, "2024-02"),
            ("evt-ok-06", 5, 9999, "5.00", 1706745720, "2024-02"),
        ]

    def test_tipos_da_silver(self, suja: dict[str, Any]) -> None:
        esquema = pq.read_schema(next((suja["saida"] / "silver" / "events")
                                      .glob("ano_mes=*/*.parquet")))
        assert {c: str(esquema.field(c).type) for c in esquema.names} == {
            "event_id": "string", "user_id": "int64", "product_id": "int64",
            "event_type": "string", "price": "decimal128(12, 2)", "ts": "int64"}

    def test_particionada_por_ano_mes(self, suja: dict[str, Any]) -> None:
        pastas = sorted(p.name for p in (suja["saida"] / "silver" / "events").iterdir()
                        if p.is_dir())
        assert pastas == ["ano_mes=2024-01", "ano_mes=2024-02"]

    def test_silver_de_produtos_fica_a_primeira_do_arquivo(self, suja: dict[str, Any]) -> None:
        silver = {x["product_id"]: (x["category"], _texto(x)["price"])
                  for x in ler(suja["saida"] / "silver" / "products")}
        assert silver == {2000: ("livros", "10.00"), 2001: ("moda", "20.00"),
                          2008: ("eletronicos", "0.00")}

    def test_quarentena_guarda_linha_original_e_motivos(self, suja: dict[str, Any]) -> None:
        quarentena = ler(suja["saida"] / "quarentena")
        linhas = BASE_SUJA.read_text(encoding="utf-8").splitlines()
        (dois,) = [q for q in quarentena if '"evt-m-13"' in q["linha_original"]]
        assert dois["motivo"] == "PRECO_INVALIDO"
        assert dois["motivos"] == ["PRECO_INVALIDO", "TS_AUSENTE"]
        assert dois["linha_original"] in linhas  # texto exato, sem reformatar
        # Produto com categoria nula: a chave aparece com null (não é omitida).
        (sem_categoria,) = [q for q in quarentena if q["base"] == "products"
                            and json.loads(q["linha_original"])["product_id"] == 2003]
        assert json.loads(sem_categoria["linha_original"])["category"] is None
        assert '"category":null' in sem_categoria["linha_original"]
        conflito = [q for q in quarentena if '"evt-conf"' in q["linha_original"]]
        assert len(conflito) == 2 and {q["motivo"] for q in conflito} == {
            "EVENT_ID_CONFLITANTE"}
        # Toda linha não vazia do raw está na silver ou na quarentena (nada some).
        eventos_q = {q["linha_original"] for q in quarentena if q["base"] == "events"}
        assert {"isto não é json", "[1, 2]"} <= eventos_q

    def test_gold_receita_por_categoria(self, suja: dict[str, Any]) -> None:
        gold = sorted((_texto(x) for x in ler(
            suja["saida"] / "gold" / "receita_por_categoria")), key=lambda x: x["category"])
        assert gold == [
            {"category": "eletronicos", "revenue": "0.00", "compras": 1},
            {"category": "livros", "revenue": "40.00", "compras": 2},
            {"category": "moda", "revenue": "20.50", "compras": 1},
        ]
        assert suja["metricas"]["gold"]["compras_sem_produto"] == 1

    def test_tipos_da_gold_sem_estreitar(self, suja: dict[str, Any]) -> None:
        # decimal(22, 2) é o tipo do SUM sobre decimal(12, 2): um cast mais
        # estreito viraria null em silêncio num estouro (ANSI desligado).
        for tabela in ("receita_por_categoria", "receita_mensal_por_categoria"):
            esquema = pq.read_schema(next((suja["saida"] / "gold" / tabela).glob("*.parquet")))
            assert str(esquema.field("revenue").type) == "decimal128(22, 2)"

    def test_gold_receita_mensal(self, suja: dict[str, Any]) -> None:
        gold = sorted((_texto(x) for x in ler(
            suja["saida"] / "gold" / "receita_mensal_por_categoria")),
            key=lambda x: (x["ano_mes"], x["category"]))
        assert gold == [
            {"ano_mes": "2024-01", "category": "livros", "revenue": "40.00", "compras": 2,
             "ticket_medio": "20.00"},
            {"ano_mes": "2024-01", "category": "moda", "revenue": "20.50", "compras": 1,
             "ticket_medio": "20.50"},
            {"ano_mes": "2024-02", "category": "eletronicos", "revenue": "0.00",
             "compras": 1, "ticket_medio": "0.00"},
        ]

    def test_reexecucao_da_o_mesmo_resultado(self, suja: dict[str, Any]) -> None:
        def retrato() -> dict[str, Any]:
            saida = suja["saida"]
            tabelas = {n: sorted(json.dumps(_texto(x), sort_keys=True, default=str)
                                 for x in ler(saida / n))
                       for n in ("silver/events", "silver/products", "quarentena",
                                 "gold/receita_por_categoria",
                                 "gold/receita_mensal_por_categoria")}
            arquivos = sorted(str(p.relative_to(saida)).split("part-")[0]
                              for p in saida.rglob("part-*"))
            return {"tabelas": tabelas, "arquivos": arquivos, "metricas": metricas(saida)}

        antes = retrato()
        r = rodar_job(suja["raw"], suja["saida"])
        assert r.returncode == 0, r.stderr[-3000:]
        assert retrato() == antes  # overwrite: nada duplicado, nada sobrando


def test_copia_sem_particao_muda_so_a_particao(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "events.jsonl").write_bytes(BASE_SUJA.read_bytes())
    gravar_produtos(raw / "products.parquet", [p for p, _ in PRODUTOS_SUJOS])
    saida, copia = tmp_path / "lake", tmp_path / "analise" / "events_sem_particao"
    r = rodar_job(raw, saida, "--copia-sem-particao", str(copia))
    assert r.returncode == 0, r.stderr[-3000:]

    particionados = sorted((saida / "silver" / "events").glob("ano_mes=*/*.parquet"))
    sem_particao = sorted(copia.glob("*.parquet"))
    assert len(sem_particao) == len(particionados) == 2  # mesmo nº de arquivos
    assert not [p for p in copia.iterdir() if p.is_dir()]  # sem pastas de partição
    # Mesmos dados (ano_mes vira coluna comum, texto), mesma compressão.
    assert sorted(json.dumps(_texto(x), sort_keys=True, default=str) for x in ler(copia)) == \
        sorted(json.dumps(_texto(x), sort_keys=True, default=str)
               for x in ler(saida / "silver" / "events"))
    esquema = pq.read_schema(sem_particao[0])
    assert str(esquema.field("ano_mes").type) == "string"
    for arquivo in (sem_particao[0], particionados[0]):
        assert pq.ParquetFile(arquivo).metadata.row_group(0).column(0).compression == "SNAPPY"
    assert metricas(saida)["copia_sem_particao"] == {"arquivos": 2, "registros": 7}


def test_sem_o_argumento_nao_grava_copia(suja: dict[str, Any]) -> None:
    assert "copia_sem_particao" not in suja["metricas"]


def test_esquema_de_produtos_errado_para_o_job(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "events.jsonl").write_bytes(BASE_SUJA.read_bytes())
    pq.write_table(pa.table({"product_id": ["2000"], "category": ["livros"],
                             "price": [10.0]}), raw / "products.parquet")
    r = rodar_job(raw, tmp_path / "lake")
    assert r.returncode != 0
    assert "esquema inesperado" in r.stderr and "product_id" in r.stderr
    assert not (tmp_path / "lake" / "silver").exists()  # falhou antes de gravar


# ============================================ volume gerado: sql e sujar_dados
@pytest.fixture(scope="module")
def gerado(tmp_path_factory: pytest.TempPathFactory) -> Path:
    destino = tmp_path_factory.mktemp("gerado")
    subprocess.run([sys.executable, str(GERADOR), "--modo", "escala", "--seed", "42",
                    "--volume", "3000", "--saida", str(destino), "--formatos",
                    "events.jsonl", "events.parquet", "products.parquet"],
                   check=True, capture_output=True, timeout=300)
    return destino


def _receita_sql(entrada: Path, saida: Path) -> dict[str, str]:
    """Saída do estágio sql, lida como texto (o contrato: CSV com 2 casas)."""
    pytest.importorskip("pyspark")
    import pyspark

    if tuple(int(p) for p in pyspark.__version__.split(".")[:2]) < (3, 5):
        pytest.skip("o estágio sql é o da imagem da prova (Spark 3.5)")
    from mercadofacil.cli import main

    assert main(["sql", "--input", str(entrada), "--output", str(saida)]) == 0
    linhas = saida.read_text(encoding="utf-8").splitlines()[1:]
    return dict(linha.split(",", 1) for linha in linhas)


def _receita_gold(saida: Path) -> dict[str, str]:
    return {x["category"]: _texto(x)["revenue"]
            for x in ler(saida / "gold" / "receita_por_categoria")}


class TestMesmaRegraDoSql:
    def test_entrada_limpa(self, gerado: Path, tmp_path: Path) -> None:
        r = rodar_job(gerado, tmp_path / "lake")
        assert r.returncode == 0, r.stderr[-3000:]
        sql = _receita_sql(gerado, tmp_path / "sql.csv")
        assert _receita_gold(tmp_path / "lake") == sql
        assert metricas(tmp_path / "lake")["events"]["quarentena"] == 0

    def test_produto_repetido_com_outra_categoria(self, gerado: Path, tmp_path: Path) -> None:
        # Uma cópia de um produto com outra categoria no INÍCIO do arquivo: a
        # cópia passa a ser a "primeira", e as duas regras têm de escolhê-la.
        entrada = tmp_path / "raw"
        entrada.mkdir()
        for nome in ("events.jsonl", "events.parquet"):
            (entrada / nome).write_bytes((gerado / nome).read_bytes())
        produtos = pq.read_table(gerado / "products.parquet").to_pylist()
        copia = dict(produtos[0], category="categoria_da_copia")
        pq.write_table(pa.Table.from_pylist([copia, *produtos]), entrada / "products.parquet")

        r = rodar_job(entrada, tmp_path / "lake")
        assert r.returncode == 0, r.stderr[-3000:]
        gold = _receita_gold(tmp_path / "lake")
        assert "categoria_da_copia" in gold  # o caso morde: a atribuição mudou
        assert gold == _receita_sql(entrada, tmp_path / "sql.csv")
        assert metricas(tmp_path / "lake")["products"]["por_motivo"] == {
            "PRODUCT_ID_DUPLICADO": 1}


def test_sujar_dados_confere_com_as_metricas(gerado: Path, tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    manifesto = tmp_path / "manifesto.json"
    origem_antes = {p.name: p.read_bytes() for p in gerado.iterdir()}
    subprocess.run([sys.executable, str(SUJAR), "--origem", str(gerado), "--destino",
                    str(raw), "--manifesto", str(manifesto), "--taxa", "0.05",
                    "--produtos-por-tipo", "3"], check=True, capture_output=True,
                   timeout=300)
    esperado = json.loads(manifesto.read_text(encoding="utf-8"))
    assert len(esperado["events"]["mutacoes_aplicadas"]) == len(
        _carregar(SUJAR, "sujar_dados").MUTACOES)  # a 5%, toda mutação aparece

    r = rodar_job(raw, tmp_path / "lake")
    assert r.returncode == 0, r.stderr[-3000:]
    m = metricas(tmp_path / "lake")
    for base in ("events", "products"):
        for chave in ("registros_raw", "silver", "quarentena", "por_motivo"):
            assert m[base][chave] == esperado[base][chave], (base, chave)
    assert m["events"]["linhas_vazias"] == esperado["events"]["linhas_vazias"]
    assert {p.name: p.read_bytes() for p in gerado.iterdir()} == origem_antes  # origem intacta


def test_regras_silver_documenta_todos_os_motivos() -> None:
    import re

    texto = (RAIZ / "aws-lab" / "REGRAS_SILVER.md").read_text(encoding="utf-8")
    documentados = set(re.findall(r"^\| `([A-Z_0-9]+)` \|", texto, flags=re.MULTILINE))
    assert documentados == set(etl.MOTIVOS_EVENTOS) | set(etl.MOTIVOS_PRODUTOS)
