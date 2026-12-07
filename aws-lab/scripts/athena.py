"""Consultas no Athena pelo AWS CLI: uma consulta, ou a comparação de organização física.

Roda no host (credenciais do Learner Lab), só com a biblioteca padrão.

    python3 aws-lab/scripts/athena.py consulta aws-lab/scripts/athena/gold_receita_por_categoria.sql
    python3 aws-lab/scripts/athena.py comparar --mes 2025-06 [--repeticoes 5]

A comparação roda cada consulta ``repeticoes`` vezes em cada tabela (``events``,
particionada por ``ano_mes``, e ``events_sem_particao``), com o reaproveitamento
de resultados desligado, e informa os bytes escaneados (que devem ser iguais
em todas as repetições) e a mediana, o mínimo e o máximo do tempo do motor.
"""

from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

PASTA_SQL = Path(__file__).resolve().parent / "athena"
INFRA = Path(__file__).resolve().parents[1] / "infra"
TABELAS = ("events", "events_sem_particao")
CONSULTAS = ("comparacao_um_mes", "comparacao_todo_periodo")


def _aws(*args: str) -> Any:
    saida = subprocess.run(["aws", *args, "--output", "json", "--region", "us-east-1"],
                           check=True, capture_output=True, text=True).stdout
    return json.loads(saida) if saida.strip() else None


def _saida_tf(nome: str) -> str:
    return subprocess.run(["terraform", f"-chdir={INFRA}", "output", "-raw", nome],
                          check=True, capture_output=True, text=True).stdout.strip()


def executar(sql: str, banco: str, workgroup: str) -> dict[str, Any]:
    """Executa e espera; devolve estado, bytes escaneados e tempos."""
    inicio = _aws("athena", "start-query-execution", "--query-string", sql,
                  "--work-group", workgroup,
                  "--query-execution-context", f"Database={banco}",
                  "--result-reuse-configuration",
                  '{"ResultReuseByAgeConfiguration":{"Enabled":false}}')
    id_consulta = inicio["QueryExecutionId"]
    while True:
        execucao = _aws("athena", "get-query-execution",
                        "--query-execution-id", id_consulta)["QueryExecution"]
        estado = execucao["Status"]["State"]
        if estado not in ("QUEUED", "RUNNING"):
            break
        time.sleep(1)
    estatisticas = execucao.get("Statistics", {})
    return {"id": id_consulta, "estado": estado,
            "motivo": execucao["Status"].get("StateChangeReason", ""),
            "bytes": estatisticas.get("DataScannedInBytes"),
            "motor_ms": estatisticas.get("EngineExecutionTimeInMillis"),
            "total_ms": estatisticas.get("TotalExecutionTimeInMillis")}


def resultados(id_consulta: str, limite: int = 60) -> list[list[str]]:
    dados = _aws("athena", "get-query-results", "--query-execution-id", id_consulta,
                 "--max-items", str(limite + 1))
    return [[c.get("VarCharValue", "") for c in linha["Data"]]
            for linha in dados["ResultSet"]["Rows"]]


def consulta(arquivo: Path) -> int:
    banco, workgroup = _saida_tf("glue_database_name"), _saida_tf("athena_workgroup")
    r = executar(arquivo.read_text(encoding="utf-8"), banco, workgroup)
    print(f"{time.strftime('%Y-%m-%d %H:%M:%S %Z')} | {arquivo.name} | {r['estado']} | "
          f"{r['bytes']} bytes escaneados | motor {r['motor_ms']} ms | total {r['total_ms']} ms")
    if r["estado"] != "SUCCEEDED":
        print(r["motivo"], file=sys.stderr)
        return 1
    for linha in resultados(r["id"]):
        print(" | ".join(linha))
    return 0


def _tamanho(prefixo: str) -> tuple[int, int]:
    """(nº de arquivos Parquet, bytes) de um prefixo do bucket."""
    bucket = _saida_tf("bucket_name")
    arquivos, total, token = 0, 0, None
    while True:
        args = ["s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefixo]
        if token:
            args += ["--starting-token", token]
        pagina = _aws(*args) or {}
        for objeto in pagina.get("Contents", []):
            if objeto["Key"].endswith(".parquet"):
                arquivos += 1
                total += objeto["Size"]
        token = pagina.get("NextToken")
        if not token:
            return arquivos, total


def comparar(mes: str, repeticoes: int) -> int:
    banco, workgroup = _saida_tf("glue_database_name"), _saida_tf("athena_workgroup")
    linhas, brutos = [], []
    for nome in CONSULTAS:
        modelo = (PASTA_SQL / f"{nome}.sql").read_text(encoding="utf-8")
        for tabela in TABELAS:
            execucoes = [executar(modelo.format(tabela=tabela, mes=mes), banco, workgroup)
                         for _ in range(repeticoes)]
            brutos.append({"consulta": nome, "tabela": tabela, "execucoes": execucoes})
            falhas = [e for e in execucoes if e["estado"] != "SUCCEEDED"]
            if falhas:
                print(f"{nome} em {tabela}: {falhas[0]['motivo']}", file=sys.stderr)
                return 1
            bytes_ = {e["bytes"] for e in execucoes}
            tempos = [e["motor_ms"] for e in execucoes]
            linhas.append(f"| {nome} | `{tabela}` | {'/'.join(map(str, sorted(bytes_)))} | "
                          f"{statistics.median(tempos):.0f} | {min(tempos)} | {max(tempos)} |")
    print(f"Comparação em {time.strftime('%Y-%m-%d %H:%M:%S %Z')}, mês '{mes}', "
          f"{repeticoes} execuções por consulta, reaproveitamento de resultados desligado.\n")
    print("| Consulta | Tabela | Bytes escaneados | Motor, mediana (ms) | mín. | máx. |")
    print("|---|---|---:|---:|---:|---:|")
    print("\n".join(linhas))
    print("\n| Tabela | Arquivos Parquet | Bytes no S3 |")
    print("|---|---:|---:|")
    for tabela, prefixo in (("events", "silver/events/"),
                            ("events_sem_particao", "analise/events_sem_particao/")):
        n, total = _tamanho(prefixo)
        print(f"| `{tabela}` | {n} | {total} |")
    destino = Path(__file__).resolve().parents[1] / "data" / "athena_comparacao.json"
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text(json.dumps(brutos, indent=2), encoding="utf-8")
    print("\nExecuções individuais em aws-lab/data/athena_comparacao.json (fora do git).")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="comando", required=True)
    p_consulta = sub.add_parser("consulta")
    p_consulta.add_argument("arquivo", type=Path)
    p_comparar = sub.add_parser("comparar")
    p_comparar.add_argument("--mes", required=True, help="AAAA-MM existente nos dados")
    p_comparar.add_argument("--repeticoes", type=int, default=5)
    args = parser.parse_args(argv)
    if args.comando == "consulta":
        return consulta(args.arquivo)
    return comparar(args.mes, args.repeticoes)


if __name__ == "__main__":
    raise SystemExit(main())
