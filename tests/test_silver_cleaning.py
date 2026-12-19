"""Unit tests for Silver layer cleansing, deduplication, and market classification."""

from datetime import date

import pandas as pd

from src.pipeline.silver import classify_market, clean_quotes_dataframe


def test_classify_market():
    assert classify_market("PETR4.SA") == "B3"
    assert classify_market(" vale3.sa ") == "B3"
    assert classify_market("AAPL") == "US"
    assert classify_market("^BVSP") == "INDEX"
    assert classify_market("^GSPC") == "INDEX"


def test_clean_quotes_filters_invalid_and_deduplicates():
    raw_df = pd.DataFrame(
        [
            # Valid B3 row
            {
                "Date": "2026-01-02",
                "Ticker": "petr4.sa",
                "Open": 36.0,
                "High": 37.5,
                "Low": 35.8,
                "Close": 37.2,
                "Adj Close": 37.2,
                "Volume": 1200000,
            },
            # Duplicate of same (ticker, date) with updated close - should win (keep="last")
            {
                "Date": "2026-01-02",
                "Ticker": "PETR4.SA",
                "Open": 36.0,
                "High": 37.8,
                "Low": 35.8,
                "Close": 37.6,
                "Adj Close": 37.6,
                "Volume": 1500000,
            },
            # Invalid negative close price - must be dropped
            {
                "Date": "2026-01-03",
                "Ticker": "VALE3.SA",
                "Open": 60.0,
                "High": 61.0,
                "Low": 59.0,
                "Close": -1.0,
                "Adj Close": -1.0,
                "Volume": 500000,
            },
            # Invalid high < low - must be dropped
            {
                "Date": "2026-01-03",
                "Ticker": "AAPL",
                "Open": 200.0,
                "High": 195.0,
                "Low": 202.0,
                "Close": 198.0,
                "Adj Close": 198.0,
                "Volume": 900000,
            },
        ]
    )

    cleaned = clean_quotes_dataframe(raw_df, source_file="dt=2026-01-03/quotes.parquet")

    assert len(cleaned) == 1
    row = cleaned.iloc[0]
    assert row["ticker"] == "PETR4.SA"
    assert row["market"] == "B3"
    assert row["trade_date"] == date(2026, 1, 2)
    assert row["close_price"] == 37.6
    assert row["volume"] == 1500000
