"""Callbacks de monitoramento e logging estruturado para a DAG do Airflow."""

import json
import logging
from datetime import datetime, timezone

logger = logging.getLogger("pipeline.monitoramento")


def _resumo_contexto(context: dict, evento: str) -> dict:
    ti = context.get("task_instance") or context.get("ti")
    dag_run = context.get("dag_run")
    dag = context.get("dag")
    exc = context.get("exception")

    resumo = {
        "evento": evento,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "dag_id": getattr(dag, "dag_id", None) or getattr(ti, "dag_id", None),
        "run_id": getattr(dag_run, "run_id", None) or getattr(ti, "run_id", None),
        "task_id": getattr(ti, "task_id", None),
        "map_index": getattr(ti, "map_index", None),
        "tentativa": getattr(ti, "try_number", None),
        "duracao_seg": round(ti.duration, 2) if getattr(ti, "duration", None) is not None else None,
        "estado": str(getattr(ti, "state", "")) if ti else str(getattr(dag_run, "state", "")),
    }
    if exc is not None:
        resumo["erro_tipo"] = type(exc).__name__
        resumo["erro_mensagem"] = str(exc)
    return resumo


def callback_sucesso_task(context: dict) -> None:
    resumo = _resumo_contexto(context, "task_sucesso")
    logger.info("[MONITORAMENTO] %s", json.dumps(resumo, ensure_ascii=False))


def callback_falha_task(context: dict) -> None:
    resumo = _resumo_contexto(context, "task_falha")
    logger.error("[MONITORAMENTO] %s", json.dumps(resumo, ensure_ascii=False))


def callback_sucesso_dag(context: dict) -> None:
    resumo = _resumo_contexto(context, "dag_sucesso")
    logger.info("[MONITORAMENTO] %s", json.dumps(resumo, ensure_ascii=False))


def callback_falha_dag(context: dict) -> None:
    resumo = _resumo_contexto(context, "dag_falha")
    logger.error("[MONITORAMENTO] %s", json.dumps(resumo, ensure_ascii=False))