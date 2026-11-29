"""
## Pipeline Eleição Presidencial 2026 (arquitetura medalhão)

Agendado pelo **Airflow** (não usa cron nem Agendador do Windows): todo dia às 02h.

    listar_tabelas → extracao_landing → landing_para_bronze → bronze_para_silver
        → validar_qualidade_silver → silver_para_gold

Monitoramento:
- Callbacks estruturados (`[MONITORAMENTO]`) registram sucesso, falha, duração e
  exceção por task e por execução da DAG nos logs do Airflow.
- Timeouts configurados por task (45 min) e por execução completa da DAG (2h).
"""

import os

import pendulum
from airflow.sdk import dag, task

from include.pipeline.monitoramento import (
    callback_falha_dag,
    callback_falha_task,
    callback_sucesso_dag,
    callback_sucesso_task,
)

SPARK_PYTHON = os.getenv("SPARK_VENV", "/opt/spark-venv") + "/bin/python"


@dag(
    dag_id="pipeline_eleicao_2026",
    schedule="0 2 * * *",  # todo dia às 02:00 (horário de Brasília)
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=pendulum.duration(hours=2),
    on_success_callback=callback_sucesso_dag,
    on_failure_callback=callback_falha_dag,
    default_args={
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=1),
        "execution_timeout": pendulum.duration(minutes=45),
        "on_success_callback": callback_sucesso_task,
        "on_failure_callback": callback_falha_task,
    },
    tags=["eleicao_2026", "medalhao", "landing", "bronze", "silver", "qualidade", "gold"],
    doc_md=__doc__,
)
def pipeline_eleicao_2026():
    @task.external_python(python=SPARK_PYTHON)
    def listar_tabelas() -> list[dict]:
        import sys
        from datetime import datetime
        from zoneinfo import ZoneInfo

        sys.path.insert(0, "/usr/local/airflow/include")
        from pipeline.extracao import listar_tabelas as listar

        carimbo = datetime.now(ZoneInfo("America/Sao_Paulo")).strftime("%Y%m%d_%H%M%S")
        tabelas = listar()
        print(f"{len(tabelas)} tabelas, carimbo {carimbo}: {tabelas}")
        return [{"tabela": t, "carimbo": carimbo} for t in tabelas]

    @task.external_python(
        python=SPARK_PYTHON,
        map_index_template="{{ task.op_kwargs['item']['tabela'] }}",
        max_active_tis_per_dag=4,  # no máximo 4 tabelas ao mesmo tempo no Postgres
    )
    def extracao_landing(item: dict) -> dict:
        import sys

        sys.path.insert(0, "/usr/local/airflow/include")
        from pipeline.extracao import extrair_tabela

        return extrair_tabela(item["tabela"], item["carimbo"])

    @task.external_python(python=SPARK_PYTHON)
    def landing_para_bronze() -> list[dict]:
        import sys

        sys.path.insert(0, "/usr/local/airflow/include")
        from pipeline.bronze import landing_para_bronze as carregar

        return carregar()

    @task.external_python(python=SPARK_PYTHON)
    def bronze_para_silver() -> list[dict]:
        import sys

        sys.path.insert(0, "/usr/local/airflow/include")
        from pipeline.silver import bronze_para_silver as transformar

        return transformar()

    @task.external_python(python=SPARK_PYTHON)
    def validar_qualidade_silver() -> dict:
        import sys

        sys.path.insert(0, "/usr/local/airflow/include")
        from pipeline.qualidade import validar_silver

        return validar_silver()

    @task.external_python(python=SPARK_PYTHON)
    def silver_para_gold() -> dict[str, str]:
        import sys

        sys.path.insert(0, "/usr/local/airflow/include")
        from pipeline.gold import silver_para_gold as publicar

        return publicar()

    (
        extracao_landing.expand(item=listar_tabelas())
        >> landing_para_bronze()
        >> bronze_para_silver()
        >> validar_qualidade_silver()
        >> silver_para_gold()
    )


pipeline_eleicao_2026()