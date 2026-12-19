"""Gold Layer: Technical indicators (SMA, EMA, RSI, Bollinger Bands) and market summaries."""

from __future__ import annotations

import logging
import math
from datetime import date, timedelta

import numpy as np
import pandas as pd

from src.config import PipelineConfig, load_config
from src.db import bulk_upsert, fetch_all_dicts, get_dw_connection

logger = logging.getLogger(__name__)

GOLD_INDICATORS_UPSERT_SQL = """
INSERT INTO gold.technical_indicators (
    ticker,
    market,
    trade_date,
    close_price,
    daily_return_pct,
    sma_7,
    sma_21,
    ema_12,
    rsi_14,
    bb_middle,
    bb_upper,
    bb_lower,
    volatility_20d,
    trend_signal,
    computed_at
)
VALUES %s
ON CONFLICT (ticker, trade_date)
DO UPDATE SET
    market           = EXCLUDED.market,
    close_price      = EXCLUDED.close_price,
    daily_return_pct = EXCLUDED.daily_return_pct,
    sma_7            = EXCLUDED.sma_7,
    sma_21           = EXCLUDED.sma_21,
    ema_12           = EXCLUDED.ema_12,
    rsi_14           = EXCLUDED.rsi_14,
    bb_middle        = EXCLUDED.bb_middle,
    bb_upper         = EXCLUDED.bb_upper,
    bb_lower         = EXCLUDED.bb_lower,
    volatility_20d   = EXCLUDED.volatility_20d,
    trend_signal     = EXCLUDED.trend_signal,
    computed_at      = NOW();
"""

GOLD_SUMMARY_UPSERT_SQL = """
INSERT INTO gold.market_daily_summary (
    market,
    trade_date,
    assets_count,
    avg_return_pct,
    top_gainer_ticker,
    top_gainer_pct,
    top_loser_ticker,
    top_loser_pct,
    total_volume,
    computed_at
)
VALUES %s
ON CONFLICT (market, trade_date)
DO UPDATE SET
    assets_count      = EXCLUDED.assets_count,
    avg_return_pct    = EXCLUDED.avg_return_pct,
    top_gainer_ticker = EXCLUDED.top_gainer_ticker,
    top_gainer_pct    = EXCLUDED.top_gainer_pct,
    top_loser_ticker  = EXCLUDED.top_loser_ticker,
    top_loser_pct     = EXCLUDED.top_loser_pct,
    total_volume      = EXCLUDED.total_volume,
    computed_at       = NOW();
"""


def _to_optional_float(value: object) -> float | None:
    """Convert pandas/numpy scalar to Python float or None if NaN/inf."""
    if value is None or pd.isna(value):
        return None
    fval = float(value)
    return None if (math.isnan(fval) or math.isinf(fval)) else round(fval, 6)


def _compute_rsi_wilder(close: pd.Series, period: int = 14) -> pd.Series:
    """Compute 14-period Relative Strength Index (RSI) using Wilder smoothing."""
    delta = close.diff()
    gain = delta.clip(lower=0.0)
    loss = -delta.clip(upper=0.0)

    avg_gain = gain.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()

    rs = avg_gain / avg_loss.replace(0.0, np.nan)
    rsi = 100.0 - (100.0 / (1.0 + rs))
    # When avg_loss is 0 and avg_gain > 0, RSI is 100; when both are 0, RSI is 50
    rsi = rsi.where(avg_loss != 0.0, np.where(avg_gain > 0.0, 100.0, 50.0))
    rsi = rsi.where(avg_gain.notna() & avg_loss.notna(), np.nan)
    return rsi


def compute_technical_indicators(silver_df: pd.DataFrame) -> pd.DataFrame:
    """Compute technical indicators per ticker from Silver OHLCV quotes."""
    if silver_df.empty:
        return pd.DataFrame()

    df = silver_df.copy()
    df["close_price"] = pd.to_numeric(df["close_price"], errors="coerce")
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").fillna(0).astype("int64")
    df = df.sort_values(["ticker", "trade_date"]).reset_index(drop=True)

    results: list[pd.DataFrame] = []
    for _, group in df.groupby("ticker", sort=False):
        g = group.copy()
        close = g["close_price"]

        g["daily_return_pct"] = close.pct_change() * 100.0
        g["sma_7"] = close.rolling(window=7, min_periods=7).mean()
        g["sma_21"] = close.rolling(window=21, min_periods=21).mean()
        g["ema_12"] = close.ewm(span=12, min_periods=12, adjust=False).mean()
        g["rsi_14"] = _compute_rsi_wilder(close, period=14)

        bb_mid = close.rolling(window=20, min_periods=20).mean()
        bb_std = close.rolling(window=20, min_periods=20).std(ddof=0)
        g["bb_middle"] = bb_mid
        g["bb_upper"] = bb_mid + (2.0 * bb_std)
        g["bb_lower"] = bb_mid - (2.0 * bb_std)

        # Annualized 20-day volatility (%)
        g["volatility_20d"] = (
            g["daily_return_pct"].rolling(window=20, min_periods=20).std(ddof=0)
            * math.sqrt(252)
        )

        g["trend_signal"] = np.where(
            g["sma_7"].notna() & g["sma_21"].notna(),
            np.where(
                g["sma_7"] > g["sma_21"],
                "BULLISH",
                np.where(g["sma_7"] < g["sma_21"], "BEARISH", "NEUTRAL"),
            ),
            "NEUTRAL",
        )
        results.append(g)

    return pd.concat(results, ignore_index=True)


def compute_market_daily_summary(indicators_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate daily market-level metrics (average return, top gainer/loser, volume)."""
    if indicators_df.empty:
        return pd.DataFrame()

    rows: list[dict[str, object]] = []
    for (market, trade_date), grp in indicators_df.groupby(["market", "trade_date"], sort=True):
        valid_returns = grp.dropna(subset=["daily_return_pct"])
        if not valid_returns.empty:
            top_gainer = valid_returns.loc[valid_returns["daily_return_pct"].idxmax()]
            top_loser = valid_returns.loc[valid_returns["daily_return_pct"].idxmin()]
            avg_ret = float(valid_returns["daily_return_pct"].mean())
            gainer_ticker = str(top_gainer["ticker"])
            gainer_pct = float(top_gainer["daily_return_pct"])
            loser_ticker = str(top_loser["ticker"])
            loser_pct = float(top_loser["daily_return_pct"])
        else:
            avg_ret = None
            gainer_ticker = None
            gainer_pct = None
            loser_ticker = None
            loser_pct = None

        rows.append(
            {
                "market": market,
                "trade_date": trade_date,
                "assets_count": int(grp["ticker"].nunique()),
                "avg_return_pct": avg_ret,
                "top_gainer_ticker": gainer_ticker,
                "top_gainer_pct": gainer_pct,
                "top_loser_ticker": loser_ticker,
                "top_loser_pct": loser_pct,
                "total_volume": int(grp["volume"].sum()),
            }
        )

    return pd.DataFrame(rows)


def build_gold_layer(
    execution_date: str,
    config: PipelineConfig | None = None,
) -> dict[str, int]:
    """Read Silver quotes, compute Gold indicators & market summaries, and UPSERT to DW."""
    cfg = config or load_config()
    ref_date = date.fromisoformat(execution_date[:10])
    # Fetch extra history so 21-day SMA and 20-day Bollinger/Volatility are populated
    window_start = ref_date - timedelta(days=max(cfg.lookback_days, 120))

    with get_dw_connection(cfg.db) as conn:
        records = fetch_all_dicts(
            conn,
            """
            SELECT ticker, market, trade_date, close_price, volume
            FROM silver.stock_quotes
            WHERE trade_date >= %s AND trade_date <= %s
            ORDER BY ticker, trade_date
            """,
            (window_start, ref_date),
        )

        if not records:
            raise ValueError(
                f"No Silver records found between {window_start} and {ref_date}."
            )

        silver_df = pd.DataFrame(records)
        indicators_df = compute_technical_indicators(silver_df)
        summary_df = compute_market_daily_summary(indicators_df)

        indicator_rows = [
            (
                row.ticker,
                row.market,
                row.trade_date,
                _to_optional_float(row.close_price),
                _to_optional_float(row.daily_return_pct),
                _to_optional_float(row.sma_7),
                _to_optional_float(row.sma_21),
                _to_optional_float(row.ema_12),
                _to_optional_float(row.rsi_14),
                _to_optional_float(row.bb_middle),
                _to_optional_float(row.bb_upper),
                _to_optional_float(row.bb_lower),
                _to_optional_float(row.volatility_20d),
                row.trend_signal,
            )
            for row in indicators_df.itertuples(index=False)
        ]

        summary_rows = [
            (
                row.market,
                row.trade_date,
                int(row.assets_count),
                _to_optional_float(row.avg_return_pct),
                row.top_gainer_ticker,
                _to_optional_float(row.top_gainer_pct),
                row.top_loser_ticker,
                _to_optional_float(row.top_loser_pct),
                int(row.total_volume),
            )
            for row in summary_df.itertuples(index=False)
        ]

        ind_count = bulk_upsert(conn, GOLD_INDICATORS_UPSERT_SQL, indicator_rows)
        sum_count = bulk_upsert(conn, GOLD_SUMMARY_UPSERT_SQL, summary_rows)

    logger.info(
        "Gold layer upserted %d indicator rows and %d market summary rows.",
        ind_count,
        sum_count,
    )
    return {"indicators_upserted": ind_count, "summaries_upserted": sum_count}
