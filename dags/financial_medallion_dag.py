"""Airflow DAG: Financial Medallion Pipeline (Bronze -> Silver -> Quality Gate -> Gold -> Alerts)."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.timetables.trigger import CronTriggerTimetable

from src.callbacks import on_dag_success, on_task_failure, on_task_retry
from src.config import load_config
from src.db import fetch_all_dicts, get_dw_connection
from src.pipeline.alerts import evaluate_and_persist_alerts
from src.pipeline.bronze import extract_to_bronze
from src.pipeline.gold import build_gold_layer
from src.pipeline.silver import transform_bronze_to_silver

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "finops-data-eng",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=10),
    "on_retry_callback": on_task_retry,
    "on_failure_callback": on_task_failure,
}


@dag(
    dag_id="finops_medallion_pipeline",
    description=(
        "Pipeline financeiro em arquitetura Medalhao (Bronze -> Silver -> Gold + Alertas) "
        "com dados da B3 e EUA via Yahoo Finance."
    ),
    default_args=DEFAULT_ARGS,
    # Segunda a sexta as 22:00 UTC (19:00 BRT), apos fechamento da B3 e NYSE/NASDAQ
    # CronTriggerTimetable: a data logica (ds) e o proprio dia do disparo, e nao o pregao anterior
    schedule=CronTriggerTimetable("0 22 * * 1-5", timezone="UTC"),
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    on_success_callback=on_dag_success,
    tags=["finops", "medallion", "b3", "yahoo-finance", "production"],
)
def finops_medallion_pipeline():
    @task(task_id="extract_bronze_quotes")
    def extract_bronze_task(ds: str | None = None) -> str:
        """Ingest raw OHLCV data from Yahoo Finance into partitioned Bronze Parquet."""
        if not ds:
            raise ValueError("Airflow logical date (ds) was not provided.")
        bronze_path = extract_to_bronze(execution_date=ds)
        logger.info("Bronze extraction completed: %s", bronze_path)
        return bronze_path

    @task(task_id="transform_silver_quotes")
    def transform_silver_task(bronze_path: str) -> int:
        """Clean, validate, classify markets, and UPSERT quotes into silver.stock_quotes."""
        upserted_rows = transform_bronze_to_silver(bronze_file_path=bronze_path)
        logger.info("Silver transformation completed: %d rows upserted.", upserted_rows)
        return upserted_rows

    @task(task_id="validate_silver_quality")
    def validate_silver_quality_task(upserted_rows: int) -> dict[str, int]:
        """Data Quality Gate ensuring Silver integrity before computing Gold indicators."""
        if upserted_rows <= 0:
            raise ValueError("Data quality check failed: 0 rows upserted into Silver.")

        cfg = load_config()
        with get_dw_connection(cfg.db) as conn:
            stats = fetch_all_dicts(
                conn,
                """
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(DISTINCT ticker) AS distinct_tickers,
                    COUNT(*) FILTER (WHERE close_price <= 0 OR close_price IS NULL) AS invalid_prices,
                    COUNT(*) FILTER (WHERE high_price < low_price) AS invalid_ranges
                FROM silver.stock_quotes
                """,
            )[0]

        if stats["invalid_prices"] > 0 or stats["invalid_ranges"] > 0:
            raise ValueError(f"Data quality gate violated in silver.stock_quotes: {stats}")

        logger.info("Silver quality gate passed: %s", stats)
        return {
            "total_rows": int(stats["total_rows"]),
            "distinct_tickers": int(stats["distinct_tickers"]),
        }

    @task(task_id="build_gold_indicators")
    def build_gold_task(quality_summary: dict[str, int], ds: str | None = None) -> dict[str, int]:
        """Compute technical indicators (SMA, EMA, RSI, Bollinger, Volatility) and market summaries."""
        if not ds:
            raise ValueError("Airflow logical date (ds) was not provided.")
        logger.info("Building Gold layer after passing Silver gate (%s).", quality_summary)
        result = build_gold_layer(execution_date=ds)
        logger.info("Gold layer completed: %s", result)
        return result

    @task(task_id="evaluate_market_alerts")
    def evaluate_alerts_task(gold_summary: dict[str, int], ds: str | None = None) -> int:
        """Evaluate technical alert rules on Gold indicators and persist idempotent alerts."""
        if not ds:
            raise ValueError("Airflow logical date (ds) was not provided.")
        logger.info("Evaluating alerts on Gold snapshot (%s).", gold_summary)
        alerts_count = evaluate_and_persist_alerts(execution_date=ds)
        logger.info("Alert evaluation completed: %d alerts persisted.", alerts_count)
        return alerts_count

    bronze_file = extract_bronze_task()
    silver_rows = transform_silver_task(bronze_file)
    quality_ok = validate_silver_quality_task(silver_rows)
    gold_stats = build_gold_task(quality_ok)
    evaluate_alerts_task(gold_stats)


finops_medallion_pipeline()
