"""Centralized configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import List


@dataclass(frozen=True)
class DatabaseConfig:
    host: str
    port: int
    user: str
    password: str
    dbname: str

    @property
    def dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} user={self.user} "
            f"password={self.password} dbname={self.dbname}"
        )


@dataclass(frozen=True)
class PipelineConfig:
    tickers: List[str]
    lookback_days: int
    bronze_base_path: Path
    rsi_overbought: float
    rsi_oversold: float
    daily_move_alert_pct: float
    alert_webhook_url: str
    db: DatabaseConfig


def load_config() -> PipelineConfig:
    """Load pipeline and database settings from environment variables."""
    raw_tickers = os.getenv(
        "TICKERS",
        "PETR4.SA,VALE3.SA,ITUB4.SA,WEGE3.SA,BOVA11.SA,AAPL,MSFT,^BVSP",
    )
    tickers = [t.strip().upper() for t in raw_tickers.split(",") if t.strip()]

    db_cfg = DatabaseConfig(
        host=os.getenv("DW_DB_HOST", "postgres-dw"),
        port=int(os.getenv("DW_DB_PORT", "5432")),
        user=os.getenv("DW_DB_USER", "finops"),
        password=os.getenv("DW_DB_PASSWORD", "finops_secret"),
        dbname=os.getenv("DW_DB_NAME", "finops_dw"),
    )

    return PipelineConfig(
        tickers=tickers,
        lookback_days=int(os.getenv("LOOKBACK_DAYS", "90")),
        bronze_base_path=Path(os.getenv("BRONZE_BASE_PATH", "/opt/airflow/data/bronze")),
        rsi_overbought=float(os.getenv("RSI_OVERBOUGHT_THRESHOLD", "70.0")),
        rsi_oversold=float(os.getenv("RSI_OVERSOLD_THRESHOLD", "30.0")),
        daily_move_alert_pct=float(os.getenv("DAILY_MOVE_ALERT_PCT", "5.0")),
        alert_webhook_url=os.getenv("ALERT_WEBHOOK_URL", "").strip(),
        db=db_cfg,
    )
