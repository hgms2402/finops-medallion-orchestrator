"""Unit tests for Gold layer technical indicators and daily market summaries."""

from datetime import date, timedelta

import pandas as pd

from src.pipeline.gold import compute_market_daily_summary, compute_technical_indicators


def _make_price_series(ticker: str, market: str, prices: list[float]) -> pd.DataFrame:
    start = date(2026, 1, 1)
    return pd.DataFrame(
        [
            {
                "ticker": ticker,
                "market": market,
                "trade_date": start + timedelta(days=i),
                "close_price": p,
                "volume": 100000 + i * 1000,
            }
            for i, p in enumerate(prices)
        ]
    )


def test_technical_indicators_uptrend():
    # 30 days of steady uptrend
    prices = [100.0 + i * 1.5 for i in range(30)]
    silver_df = _make_price_series("PETR4.SA", "B3", prices)

    gold_df = compute_technical_indicators(silver_df)
    last = gold_df.iloc[-1]

    assert len(gold_df) == 30
    assert last["sma_7"] > last["sma_21"]
    assert last["trend_signal"] == "BULLISH"
    assert 0.0 <= last["rsi_14"] <= 100.0
    assert last["rsi_14"] > 70.0  # pure uptrend must have high RSI
    assert last["bb_lower"] < last["bb_middle"] < last["bb_upper"]
    assert last["volatility_20d"] >= 0.0


def test_technical_indicators_downtrend():
    # 30 days of steady downtrend
    prices = [200.0 - i * 2.0 for i in range(30)]
    silver_df = _make_price_series("VALE3.SA", "B3", prices)

    gold_df = compute_technical_indicators(silver_df)
    last = gold_df.iloc[-1]

    assert last["sma_7"] < last["sma_21"]
    assert last["trend_signal"] == "BEARISH"
    assert last["rsi_14"] < 30.0  # pure downtrend must have low RSI


def test_market_daily_summary_aggregation():
    df_a = _make_price_series("PETR4.SA", "B3", [10.0, 11.0])  # +10%
    df_b = _make_price_series("VALE3.SA", "B3", [20.0, 19.0])  # -5%
    silver_df = pd.concat([df_a, df_b], ignore_index=True)

    indicators = compute_technical_indicators(silver_df)
    summary = compute_market_daily_summary(indicators)

    day2 = summary[summary["trade_date"] == date(2026, 1, 2)].iloc[0]
    assert day2["market"] == "B3"
    assert day2["assets_count"] == 2
    assert day2["top_gainer_ticker"] == "PETR4.SA"
    assert round(day2["top_gainer_pct"], 2) == 10.0
    assert day2["top_loser_ticker"] == "VALE3.SA"
    assert round(day2["top_loser_pct"], 2) == -5.0
    assert round(day2["avg_return_pct"], 2) == 2.5
