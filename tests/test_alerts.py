"""Unit tests for deterministic market alert rule evaluation."""

from datetime import date

import pandas as pd

from src.pipeline.alerts import evaluate_alert_rules


def test_evaluate_alert_rules_triggers_expected_alerts():
    snapshot = pd.DataFrame(
        [
            # Overbought + Bollinger Upper Breakout + High Daily Move
            {
                "ticker": "WEGE3.SA",
                "trade_date": date(2026, 2, 10),
                "close_price": 55.0,
                "daily_return_pct": 6.4,
                "rsi_14": 76.5,
                "bb_upper": 53.0,
                "bb_lower": 45.0,
            },
            # Oversold + Bollinger Lower Breakout
            {
                "ticker": "VALE3.SA",
                "trade_date": date(2026, 2, 10),
                "close_price": 52.0,
                "daily_return_pct": -2.1,
                "rsi_14": 24.0,
                "bb_upper": 65.0,
                "bb_lower": 54.0,
            },
            # Normal ticker - no alerts
            {
                "ticker": "ITUB4.SA",
                "trade_date": date(2026, 2, 10),
                "close_price": 34.0,
                "daily_return_pct": 0.5,
                "rsi_14": 52.0,
                "bb_upper": 36.0,
                "bb_lower": 31.0,
            },
        ]
    )

    alerts = evaluate_alert_rules(
        snapshot,
        rsi_overbought=70.0,
        rsi_oversold=30.0,
        daily_move_pct=5.0,
    )

    alert_keys = {(a.ticker, a.alert_type) for a in alerts}
    assert alert_keys == {
        ("WEGE3.SA", "RSI_OVERBOUGHT"),
        ("WEGE3.SA", "BOLLINGER_BREAKOUT_UP"),
        ("WEGE3.SA", "HIGH_DAILY_MOVE"),
        ("VALE3.SA", "RSI_OVERSOLD"),
        ("VALE3.SA", "BOLLINGER_BREAKOUT_DOWN"),
    }
