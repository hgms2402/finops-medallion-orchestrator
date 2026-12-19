"""Silver Layer: Data cleansing, typing, market classification, and idempotent DW upsert."""

from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

from src.config import PipelineConfig, load_config
from src.db import bulk_upsert, get_dw_connection

logger = logging.getLogger(__name__)

SILVER_UPSERT_SQL = """
INSERT INTO silver.stock_quotes (
    ticker,
    market,
    trade_date,
    open_price,
    high_price,
    low_price,
    close_price,
    adj_close,
    volume,
    source_file,
    loaded_at
)
VALUES %s
ON CONFLICT (ticker, trade_date)
DO UPDATE SET
    market      = EXCLUDED.market,
    open_price  = EXCLUDED.open_price,
    high_price  = EXCLUDED.high_price,
    low_price   = EXCLUDED.low_price,
    close_price = EXCLUDED.close_price,
    adj_close   = EXCLUDED.adj_close,
    volume      = EXCLUDED.volume,
    source_file = EXCLUDED.source_file,
    loaded_at   = NOW();
"""


def classify_market(ticker: str) -> str:
    """Classify a financial ticker into INDEX, B3, or US market."""
    normalized = ticker.strip().upper()
    if normalized.startswith("^"):
        return "INDEX"
    if normalized.endswith(".SA"):
        return "B3"
    return "US"


def clean_quotes_dataframe(raw_df: pd.DataFrame, source_file: str) -> pd.DataFrame:
    """Clean, validate, type-cast, and deduplicate raw OHLCV quotes."""
    if raw_df.empty:
        return pd.DataFrame(
            columns=[
                "ticker",
                "market",
                "trade_date",
                "open_price",
                "high_price",
                "low_price",
                "close_price",
                "adj_close",
                "volume",
                "source_file",
            ]
        )

    df = raw_df.copy()

    # Standardize column names regardless of Yahoo Finance casing
    rename_map = {
        "Date": "trade_date",
        "Datetime": "trade_date",
        "Ticker": "ticker",
        "Open": "open_price",
        "High": "high_price",
        "Low": "low_price",
        "Close": "close_price",
        "Adj Close": "adj_close",
        "Volume": "volume",
    }
    df = df.rename(columns={k: v for k, v in rename_map.items() if k in df.columns})

    if "adj_close" not in df.columns:
        df["adj_close"] = df["close_price"]

    df["ticker"] = df["ticker"].astype(str).str.strip().str.upper()
    df["trade_date"] = pd.to_datetime(df["trade_date"], errors="coerce").dt.date

    numeric_cols = ["open_price", "high_price", "low_price", "close_price", "adj_close"]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").fillna(0).astype("int64")
    df["volume"] = df["volume"].clip(lower=0)

    # Data quality filters
    initial_count = len(df)
    df = df.dropna(subset=["ticker", "trade_date", "open_price", "high_price", "low_price", "close_price"])
    df = df[
        (df["ticker"] != "")
        & (df["close_price"] > 0)
        & (df["open_price"] > 0)
        & (df["high_price"] >= df["low_price"])
    ]

    # Deduplicate deterministically by natural key (ticker, trade_date)
    df = df.sort_values(["ticker", "trade_date"]).drop_duplicates(
        subset=["ticker", "trade_date"], keep="last"
    )

    dropped = initial_count - len(df)
    if dropped > 0:
        logger.info("Silver cleaning filtered/deduplicated %d invalid or duplicate rows.", dropped)

    df["market"] = df["ticker"].map(classify_market)
    df["source_file"] = source_file

    return df[
        [
            "ticker",
            "market",
            "trade_date",
            "open_price",
            "high_price",
            "low_price",
            "close_price",
            "adj_close",
            "volume",
            "source_file",
        ]
    ].reset_index(drop=True)


def transform_bronze_to_silver(
    bronze_file_path: str,
    config: PipelineConfig | None = None,
) -> int:
    """Read Bronze Parquet, apply Silver quality rules, and UPSERT into PostgreSQL DW."""
    cfg = config or load_config()
    path = Path(bronze_file_path)
    if not path.exists():
        raise FileNotFoundError(f"Bronze file not found: {bronze_file_path}")

    raw_df = pd.read_parquet(path)
    clean_df = clean_quotes_dataframe(raw_df, source_file=str(path))

    if clean_df.empty:
        raise ValueError(f"No valid rows remained after Silver cleaning for {bronze_file_path}")

    rows = [
        (
            row.ticker,
            row.market,
            row.trade_date,
            float(row.open_price),
            float(row.high_price),
            float(row.low_price),
            float(row.close_price),
            float(row.adj_close) if pd.notna(row.adj_close) else None,
            int(row.volume),
            row.source_file,
        )
        for row in clean_df.itertuples(index=False)
    ]

    with get_dw_connection(cfg.db) as conn:
        upserted = bulk_upsert(conn, SILVER_UPSERT_SQL, rows)

    logger.info("Silver layer upserted %d clean rows into silver.stock_quotes.", upserted)
    return upserted
