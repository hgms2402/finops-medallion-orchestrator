"""Airflow lifecycle callbacks for observability and pipeline audit logging."""

from __future__ import annotations

import logging
from typing import Any, Mapping

from src.config import load_config
from src.db import get_dw_connection

logger = logging.getLogger(__name__)


def _record_pipeline_event(
    dag_id: str,
    run_id: str,
    task_id: str,
    event_type: str,
    try_number: int = 1,
    details: str | None = None,
) -> None:
    """Persist an execution lifecycle event in monitoring.pipeline_runs."""
    try:
        cfg = load_config()
        with get_dw_connection(cfg.db) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO monitoring.pipeline_runs
                        (dag_id, run_id, task_id, event_type, try_number, details)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (dag_id, run_id, task_id, event_type, try_number, details),
                )
    except Exception as exc:  # pragma: no cover - defensive observability hook
        logger.warning("Failed to persist pipeline audit event (%s): %s", event_type, exc)


def on_task_retry(context: Mapping[str, Any]) -> None:
    """Callback triggered whenever an Airflow task fails and schedules a retry."""
    ti = context["task_instance"]
    exc = context.get("exception")
    msg = f"Retry scheduled for {ti.dag_id}.{ti.task_id} (try #{ti.try_number}): {exc}"
    logger.warning(msg)
    _record_pipeline_event(
        dag_id=ti.dag_id,
        run_id=str(context.get("run_id", "")),
        task_id=ti.task_id,
        event_type="RETRY",
        try_number=ti.try_number,
        details=str(exc) if exc else None,
    )


def on_task_failure(context: Mapping[str, Any]) -> None:
    """Callback triggered when an Airflow task exhausts all retries and fails."""
    ti = context["task_instance"]
    exc = context.get("exception")
    msg = f"Task FAILED permanently: {ti.dag_id}.{ti.task_id} (try #{ti.try_number}): {exc}"
    logger.error(msg)
    _record_pipeline_event(
        dag_id=ti.dag_id,
        run_id=str(context.get("run_id", "")),
        task_id=ti.task_id,
        event_type="FAILURE",
        try_number=ti.try_number,
        details=str(exc) if exc else None,
    )


def on_dag_success(context: Mapping[str, Any]) -> None:
    """Callback triggered when the entire DAG run completes successfully."""
    dag = context["dag"]
    run_id = str(context.get("run_id", ""))
    logger.info("DAG %s completed successfully (run_id=%s).", dag.dag_id, run_id)
    _record_pipeline_event(
        dag_id=dag.dag_id,
        run_id=run_id,
        task_id="__dag__",
        event_type="SUCCESS",
        try_number=1,
        details="All medallion layers and alert checks completed.",
    )
