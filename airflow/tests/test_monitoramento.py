"""Testes de configuração de agendamento e callbacks de monitoramento."""

import logging
from types import SimpleNamespace

from airflow.models import DagBag

from include.pipeline.monitoramento import (
    callback_falha_dag,
    callback_falha_task,
    callback_sucesso_dag,
    callback_sucesso_task,
)


def test_agendamento_e_callbacks_dag():
    dagbag = DagBag(dag_folder="/usr/local/airflow/dags", include_examples=False)
    assert not dagbag.import_errors, f"Erros ao importar DAGs: {dagbag.import_errors}"

    dag = dagbag.dags.get("pipeline_eleicao_2026")
    assert dag is not None
    assert dag.schedule == "0 2 * * *"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.dagrun_timeout is not None
    assert dag.on_success_callback is not None
    assert dag.on_failure_callback is not None
    assert dag.default_args.get("execution_timeout") is not None
    assert dag.default_args.get("on_success_callback") is not None
    assert dag.default_args.get("on_failure_callback") is not None


def test_callbacks_registram_logs_estruturados(caplog):
    contexto = {
        "dag": SimpleNamespace(dag_id="pipeline_eleicao_2026"),
        "dag_run": SimpleNamespace(run_id="manual__teste", state="failed"),
        "task_instance": SimpleNamespace(
            dag_id="pipeline_eleicao_2026",
            run_id="manual__teste",
            task_id="bronze_para_silver",
            map_index=-1,
            try_number=1,
            duration=12.345,
            state="failed",
        ),
        "exception": ValueError("falha simulada"),
    }

    with caplog.at_level(logging.INFO, logger="pipeline.monitoramento"):
        callback_sucesso_task(contexto)
        callback_falha_task(contexto)
        callback_sucesso_dag(contexto)
        callback_falha_dag(contexto)

    mensagens = [reg.message for reg in caplog.records]
    assert any('"evento": "task_sucesso"' in m for m in mensagens)
    assert any('"evento": "task_falha"' in m and "falha simulada" in m for m in mensagens)
    assert any('"evento": "dag_sucesso"' in m for m in mensagens)
    assert any('"evento": "dag_falha"' in m for m in mensagens)