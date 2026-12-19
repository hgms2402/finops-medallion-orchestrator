"""Bronze Layer: Raw OHLCV ingestion from Yahoo Finance into partitioned Parquet files."""

from __future__ import annotations

import logging
import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Sequence

import pandas as pd
import yfinance as yf

from src.config import PipelineConfig, load_config

logger = logging.getLogger(__name__)


def _download_single_ticker(
    ticker: str,
    start_date: date,
    end_date: date,
    max_attempts: int = 3,
    backoff_seconds: float = 2.0,
) -> pd.DataFrame:
    """Download historical daily OHLCV for one ticker with local retry + backoff."""
    last_error: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            df = yf.download(
                tickers=ticker,
                start=start_date.isoformat(),
                end=(end_date + timedelta(days=1)).isoformat(),
                interval="1d",
                auto_adjust=False,
                progress=False,
                threads=False,
            )
            if df is None or df.empty:
                logger.warning("No data returned for %s (attempt %d/%d)", ticker, attempt, max_attempts)
                time.sleep(backoff_seconds * attempt)
                continue

            # Flatten MultiIndex columns returned by newer yfinance versions
            if isinstance(df.columns, pd.MultiIndex):
                df.columns = [col[0] for col in df.columns]

            df = df.reset_index()
            df["Ticker"] = ticker
            return df
        except Exception as exc:
            last_error = exc
            logger.warning(
                "Error downloading %s (attempt %d/%d): %s",
                ticker,
                attempt,
                max_attempts,
                exc,
            )
            if attempt < max_attempts:
                time.sleep(backoff_seconds * attempt)

    if last_error is not None:
        logger.error("Exhausted retries for ticker %s: %s", ticker, last_error)
    return pd.DataFrame()


def extract_to_bronze(
    execution_date: str,
    config: PipelineConfig | None = None,
    tickers_override: Sequence[str] | None = None,
) -> str:
    """Extract raw stock quotes from Yahoo Finance and persist atomically to Bronze Parquet.

    Idempotency strategy:
        Each execution_date maps deterministically to `dt=YYYY-MM-DD/quotes.parquet`.
        Data is written to a temporary file and atomically swapped via `os.replace`,
        so re-running the same execution_date overwrites the partition cleanly.

    Returns:
        Absolute path to the generated Bronze Parquet file.
    """
    cfg = config or load_config()
    tickers = list(tickers_override) if tickers_override else cfg.tickers

    ref_date = date.fromisoformat(execution_date[:10])
    # Guard against future logical dates by clamping to today UTC
    today_utc = datetime.now(timezone.utc).date()
    effective_end = min(ref_date, today_utc)
    start_date = effective_end - timedelta(days=cfg.lookback_days)

    logger.info(
        "Starting Bronze extraction for %d tickers | window=%s..%s | partition=%s",
        len(tickers),
        start_date,
        effective_end,
        execution_date[:10],
    )

    frames: list[pd.DataFrame] = []
    failed_tickers: list[str] = []

    for ticker in tickers:
        ticker_df = _download_single_ticker(ticker, start_date, effective_end)
        if ticker_df.empty:
            failed_tickers.append(ticker)
        else:
            frames.append(ticker_df)

    if not frames:
        raise RuntimeError(
            f"Bronze extraction failed: no data retrieved for any ticker ({tickers})."
        )

    if failed_tickers:
        logger.warning("Tickers with empty/failed extraction: %s", failed_tickers)

    raw_df = pd.concat(frames, ignore_index=True)
    raw_df["_ingested_at"] = datetime.now(timezone.utc).isoformat()
    raw_df["_execution_date"] = execution_date[:10]
    raw_df["_source"] = "yahoo_finance"

    partition_dir: Path = cfg.bronze_base_path / f"dt={execution_date[:10]}"
    partition_dir.mkdir(parents=True, exist_ok=True)
    target_file = partition_dir / "quotes.parquet"
    tmp_file = partition_dir / "quotes.parquet.tmp"

    raw_df.to_parquet(tmp_file, index=False, engine="pyarrow")
    os.replace(tmp_file, target_file)

    logger.info(
        "Bronze layer persisted %d raw rows across %d tickers to %s",
        len(raw_df),
        raw_df["Ticker"].nunique(),
        target_file,
    )
    return str(target_file)
