"""Conferências estáticas da infra (aws-lab/infra) e dos scripts da nuvem.

Rodam no container, sem Terraform e sem AWS. O fmt, o validate e o plan ficam
com o aws-lab/scripts/checar_terraform.sh (host). Aqui se confere o que liga
as peças: argumentos do job × Terraform, saídas do job × crawlers × consultas,
requisitos do enunciado e ausência de segredos.
"""

from __future__ import annotations

import importlib.util
import re
import subprocess
import sys
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
INFRA = RAIZ / "aws-lab" / "infra"
SCRIPTS = RAIZ / "aws-lab" / "scripts"


def _tf() -> str:
    return "\n".join(p.read_text(encoding="utf-8") for p in sorted(INFRA.glob("*.tf")))


def _job() -> object:
    spec = importlib.util.spec_from_file_location(
        "etl_infra", RAIZ / "aws-lab" / "job" / "etl_mercadofacil.py")
    assert spec and spec.loader
    modulo = importlib.util.module_from_spec(spec)
    sys.modules["etl_infra"] = modulo
    spec.loader.exec_module(modulo)
    return modulo


def test_provider_aws_fixado_em_5_31_0() -> None:
    assert re.search(r'source\s*=\s*"hashicorp/aws"\s*\n\s*version\s*=\s*"5\.31\.0"', _tf())
    lock = (INFRA / ".terraform.lock.hcl").read_text(encoding="utf-8")
    assert 'version     = "5.31.0"' in lock
    assert len(re.findall(r'"zh:[0-9a-f]{64}"', lock)) >= 5  # hashes de várias plataformas


def test_sem_recursos_bloqueados_ou_proibidos() -> None:
    tf = _tf()
    assert not re.search(r'resource\s+"aws_s3_bucket"\s', tf)  # bloqueado pela SCP
    assert not re.search(r'resource\s+"aws_iam_', tf)  # o enunciado proíbe criar IAM
    assert 'name            = "glueetl"' in tf and 'glue_version      = "4.0"' in tf
    assert "role_arn    = var.lab_role_arn" in tf


def test_ao_menos_3_outputs_sem_role_nem_conta() -> None:
    # O corpo vai até o "}" no início da linha (o "${...}" interno não fecha o bloco).
    outputs = re.findall(r'output\s+"([a-z_]+)"\s*\{(.*?)\n\}',
                         (INFRA / "outputs.tf").read_text(encoding="utf-8"), flags=re.DOTALL)
    assert len(outputs) >= 3
    for nome, corpo in outputs:
        assert "lab_role_arn" not in corpo and "account" not in corpo, nome


def test_argumentos_do_job_no_terraform_existem_no_script() -> None:
    tf = (INFRA / "glue.tf").read_text(encoding="utf-8")
    bloco = re.search(r"default_arguments = \{(.*?)\n  \}", tf, flags=re.DOTALL).group(1)
    do_tf = set(re.findall(r'"(--[a-z-]+)"', bloco))
    do_glue = {"--TempDir", "--job-language", "--enable-continuous-cloudwatch-log",
               "--enable-metrics"}
    do_script = do_tf - do_glue
    # A cópia sem partição não é padrão: só a execução da comparação a pede.
    assert do_script == {"--raw", "--saida"}
    args = _job()._argumentos(  # type: ignore[attr-defined]
        [x for a in sorted(do_tf) for x in (a, "valor")])
    assert (args.raw, args.saida, args.copia_sem_particao) == ("valor", "valor", None)


def test_copia_sem_particao_so_na_execucao_da_comparacao() -> None:
    glue = (SCRIPTS / "executar_glue.sh").read_text(encoding="utf-8")
    assert '--comparacao' in glue
    assert '\\"--copia-sem-particao\\":\\"s3://${BUCKET}/analise/events_sem_particao/\\"' in glue
    args = _job()._argumentos(  # type: ignore[attr-defined]
        ["--raw", "r", "--saida", "s", "--copia-sem-particao", "c"])
    assert args.copia_sem_particao == "c"


def _bloco(nome: str) -> str:
    tf = (INFRA / "s3.tf").read_text(encoding="utf-8")
    return re.search(r'resource "terraform_data" "%s" \{(.*?)\n\}' % nome, tf,
                     flags=re.DOTALL).group(1)


def test_reserva_cli_so_recria_o_bucket_quando_o_nome_muda() -> None:
    # Mudar uma garantia não pode substituir o recurso cujo destroy faz rb --force.
    bucket = _bloco("bucket_cli")
    assert "triggers_replace = [local.bucket]" in bucket and "rb s3://" in bucket
    privado = _bloco("bucket_cli_privado")
    assert "local.comandos_privado_cli" in privado and "when" not in privado


def test_crawlers_apontam_para_o_que_o_job_grava() -> None:
    tf = (INFRA / "glue.tf").read_text(encoding="utf-8")
    alvos = set(re.findall(r'path\s*=\s*"\$\{local\.s3\}/([a-z_/]+)/"', tf))
    assert alvos == {"gold/receita_por_categoria", "gold/receita_mensal_por_categoria",
                     "silver/events", "analise/events_sem_particao"}
    job = (RAIZ / "aws-lab" / "job" / "etl_mercadofacil.py").read_text(encoding="utf-8")
    for alvo in alvos - {"analise/events_sem_particao"}:
        partes = alvo.split("/")
        assert f'_caminho(saida, "{partes[0]}", "{partes[1]}")' in job, alvo
    assert "analise/events_sem_particao/" in (SCRIPTS / "executar_glue.sh").read_text(
        encoding="utf-8")


def test_crawlers_so_depois_do_bucket() -> None:
    # O alvo do crawler vem de uma variável, sem referência à stack: sem o
    # depends_on, o Terraform criava o crawler em paralelo com o bucket e o
    # Glue recusava o alvo (404), como na 1ª sessão do B13.
    tf = (INFRA / "glue.tf").read_text(encoding="utf-8")
    for nome in ("gold", "silver"):
        bloco = re.search(r'resource "aws_glue_crawler" "%s" \{(.*?)\n\}' % nome, tf,
                          flags=re.DOTALL).group(1)
        assert "depends_on = [terraform_data.esvaziador]" in bloco, nome


def test_consultas_usam_as_tabelas_dos_crawlers() -> None:
    tabelas = {"receita_por_categoria", "receita_mensal_por_categoria"}
    for arquivo in (SCRIPTS / "athena").glob("gold_*.sql"):
        assert re.search(r"FROM (\w+)", arquivo.read_text(encoding="utf-8")).group(1) in tabelas
    for arquivo in (SCRIPTS / "athena").glob("comparacao_*.sql"):
        texto = arquivo.read_text(encoding="utf-8")
        assert "FROM {tabela}" in texto
    athena = (SCRIPTS / "athena.py").read_text(encoding="utf-8")
    assert 'TABELAS = ("events", "events_sem_particao")' in athena


def test_sem_segredos_versionaveis() -> None:
    # terraform.tfvars e *.tfstate existem durante uma sessão do Lab: o que se
    # exige é que fiquem fora do git (teste do .gitignore) e da imagem.
    dockerignore = (RAIZ / ".dockerignore").read_text(encoding="utf-8")
    for padrao in ("*.tfvars", "*.tfstate"):
        assert padrao in dockerignore, padrao
    exemplo = (INFRA / "terraform.tfvars.example").read_text(encoding="utf-8")
    contas = set(re.findall(r"\b\d{12}\b", exemplo))
    assert contas == {"123456789012"}  # só a conta fictícia
    for arquivo in [*INFRA.glob("*.tf"), *SCRIPTS.glob("*.sh"), *SCRIPTS.glob("*.py")]:
        texto = arquivo.read_text(encoding="utf-8")
        assert not re.search(r"(AKIA|ASIA)[A-Z0-9]{16}", texto), arquivo
        assert "aws_secret_access_key" not in texto.lower(), arquivo


@pytest.mark.skipif(not (RAIZ / ".gitignore").exists(),
                    reason="o .dockerignore não copia o .gitignore para a imagem")
def test_gitignore_versiona_o_lock_e_ignora_estado_e_segredos() -> None:
    for gitignore in (RAIZ / ".gitignore", RAIZ / "aws-lab" / ".gitignore"):
        linhas = [l.strip() for l in gitignore.read_text(encoding="utf-8").splitlines()
                  if l.strip() and not l.startswith("#")]
        assert ".terraform.lock.hcl" not in linhas, gitignore
        for padrao in ("*.tfstate", ".env"):
            assert padrao in linhas, (gitignore, padrao)


@pytest.mark.parametrize("script", sorted(p.name for p in SCRIPTS.glob("*.sh")))
def test_scripts_bash_sem_erro_de_sintaxe(script: str) -> None:
    subprocess.run(["bash", "-n", str(SCRIPTS / script)], check=True)


def test_scripts_da_nuvem_carregam_credenciais_sem_exibir() -> None:
    comum = (SCRIPTS / "comum.sh").read_text(encoding="utf-8")
    assert "set -a" in comum and ". \"${RAIZ}/aws-lab/.env\"" in comum
    for script in SCRIPTS.glob("*.sh"):
        texto = script.read_text(encoding="utf-8")
        assert not re.search(r"(cat|echo|env\b).*\.env", texto.replace("aws-lab/.env (", "")), \
            script


def test_mascara_cobre_a_conta_inteira_e_a_truncada() -> None:
    # B13: o Terraform encurta o ARN ("us-east-1:033871...") e o sed de 12
    # dígitos deixava passar os 6 primeiros dígitos da conta.
    entrada = ("id=arn:aws:cloudformation:us-east-1:123456...t/x\n"
               "conta 123456789012 chave " + "AKIA" + "ABCDEFGHIJKLMNOP" + "\n")
    for script in ("comum.sh", "registrar.sh"):
        texto = (SCRIPTS / script).read_text(encoding="utf-8")
        regras = re.search(r"sed -uE '([^']+)'", texto).group(1)
        saida = subprocess.run(["sed", "-E", regras], input=entrada, text=True,
                               capture_output=True, check=True).stdout
        assert not re.search(r"\d{6}", saida), (script, saida)
        assert "AKIA" not in saida, script
    encerrar = (SCRIPTS / "encerrar_sessao.sh").read_text(encoding="utf-8")
    assert "destroy -auto-approve -no-color 2>&1 | mascarar" in encerrar
    assert 'read -r -p' in encerrar and '"$CONFIRMA" == "sim"' in encerrar


def test_credenciais_validadas_com_chamada_real() -> None:
    # B13: o sts responde até com as credenciais canceladas (voc-cancel-cred).
    comum = (SCRIPTS / "comum.sh").read_text(encoding="utf-8")
    assert "aws sts get-caller-identity" in comum
    assert "aws s3api list-buckets" in comum


def test_envio_com_paralelismo_configuravel() -> None:
    envio = (SCRIPTS / "enviar_raw.sh").read_text(encoding="utf-8")
    assert '"${S3_PARALELO:-}"' in envio and "max_concurrent_requests" in envio
    assert "AWS_CONFIG_FILE" in envio and 'rm -f "${CONFIG_TMP:?}"' in envio


def test_arrays_vazios_com_set_u_no_bash_antigo() -> None:
    # No bash < 4.4 (o do macOS é 3.2), "${A[@]}" com A vazio e set -u aborta.
    for script, array in (("gerar_escala.sh", "VOLUME_ARG"), ("executar_glue.sh", "EXTRA")):
        texto = (SCRIPTS / script).read_text(encoding="utf-8")
        assert '${%s[@]+"${%s[@]}"}' % (array, array) in texto, script
    sonda = (SCRIPTS / "sonda_lab.sh").read_text(encoding="utf-8")
    assert "[[ ${#NEGADOS[@]} -gt 0 ]] && printf" in sonda
