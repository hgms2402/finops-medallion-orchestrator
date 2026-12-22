"""Alerting Layer: Evaluate Gold technical indicators and persist idempotent market alerts."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import pandas as pd
import requests

from src.config import PipelineConfig, load_config
from src.db import bulk_upsert, fetch_all_dicts, get_dw_connection

logger = logging.getLogger(__name__)

ALERTS_UPSERT_SQL = """
INSERT INTO monitoring.market_alerts (
    ticker,
    trade_date,
    alert_type,
    severity,
    metric_value,
    threshold_value,
    message,
    notified
)
VALUES %s
ON CONFLICT (ticker, trade_date, alert_type)
DO UPDATE SET
    severity        = EXCLUDED.severity,
    metric_value    = EXCLUDED.metric_value,
    threshold_value = EXCLUDED.threshold_value,
    message         = EXCLUDED.message,
    notified        = monitoring.market_alerts.notified OR EXCLUDED.notified;
"""


@dataclass(frozen=True)
class MarketAlert:
    ticker: str
    trade_date: date
    alert_type: str
    severity: str
    metric_value: float
    threshold_value: float
    message: str


def evaluate_alert_rules(
    latest_indicators: pd.DataFrame,
    rsi_overbought: float = 70.0,
    rsi_oversold: float = 30.0,
    daily_move_pct: float = 5.0,
) -> list[MarketAlert]:
    """Evaluate deterministic technical alert rules on the latest indicator snapshot."""
    alerts: list[MarketAlert] = []
    if latest_indicators.empty:
        return alerts

    for row in latest_indicators.itertuples(index=False):
        ticker = str(row.ticker)
        tdate = row.trade_date
        close = float(row.close_price)

        if pd.notna(row.rsi_14):
            rsi = float(row.rsi_14)
            if rsi >= rsi_overbought:
                alerts.append(
                    MarketAlert(
                        ticker=ticker,
                        trade_date=tdate,
                        alert_type="RSI_OVERBOUGHT",
                        severity="WARNING",
                        metric_value=round(rsi, 2),
                        threshold_value=rsi_overbought,
                        message=(
                            f"{ticker} em zona de sobrecompra: RSI(14)={rsi:.2f} "
                            f"(>= {rsi_overbought:.1f}) em {tdate}."
                        ),
                    )
                )
            elif rsi <= rsi_oversold:
                alerts.append(
                    MarketAlert(
                        ticker=ticker,
                        trade_date=tdate,
                        alert_type="RSI_OVERSOLD",
                        severity="WARNING",
                        metric_value=round(rsi, 2),
                        threshold_value=rsi_oversold,
                        message=(
                            f"{ticker} em zona de sobrevenda: RSI(14)={rsi:.2f} "
                            f"(<= {rsi_oversold:.1f}) em {tdate}."
                        ),
                    )
                )

        if pd.notna(row.bb_upper) and close > float(row.bb_upper):
            bb_up = float(row.bb_upper)
            alerts.append(
                MarketAlert(
                    ticker=ticker,
                    trade_date=tdate,
                    alert_type="BOLLINGER_BREAKOUT_UP",
                    severity="INFO",
                    metric_value=round(close, 4),
                    threshold_value=round(bb_up, 4),
                    message=(
                        f"{ticker} rompeu Banda de Bollinger superior: "
                        f"Close={close:.2f} > Upper={bb_up:.2f} em {tdate}."
                    ),
                )
            )

        if pd.notna(row.bb_lower) and close < float(row.bb_lower):
            bb_low = float(row.bb_lower)
            alerts.append(
                MarketAlert(
                    ticker=ticker,
                    trade_date=tdate,
                    alert_type="BOLLINGER_BREAKOUT_DOWN",
                    severity="WARNING",
                    metric_value=round(close, 4),
                    threshold_value=round(bb_low, 4),
                    message=(
                        f"{ticker} rompeu Banda de Bollinger inferior: "
                        f"Close={close:.2f} < Lower={bb_low:.2f} em {tdate}."
                    ),
                )
            )

        if pd.notna(row.daily_return_pct) and abs(float(row.daily_return_pct)) >= daily_move_pct:
            ret = float(row.daily_return_pct)
            direction = "alta" if ret > 0 else "queda"
            alerts.append(
                MarketAlert(
                    ticker=ticker,
                    trade_date=tdate,
                    alert_type="HIGH_DAILY_MOVE",
                    severity="HIGH",
                    metric_value=round(ret, 2),
                    threshold_value=daily_move_pct,
                    message=(
                        f"{ticker} registrou forte {direction} diária: "
                        f"{ret:+.2f}% (limite +/-{daily_move_pct:.1f}%) em {tdate}."
                    ),
                )
            )

    return alerts


def _dispatch_webhook(webhook_url: str, alerts: list[MarketAlert]) -> bool:
    """Send alert summary to an optional webhook (Discord/Slack/ntfy compatible)."""
    if not webhook_url or not alerts:
        return False

    summary_lines = [f"[{a.severity}] {a.message}" for a in alerts]
    payload = {
        "content": "FinOps Medallion Alerts:\n" + "\n".join(summary_lines),
        "text": "FinOps Medallion Alerts:\n" + "\n".join(summary_lines),
    }
    try:
        resp = requests.post(webhook_url, json=payload, timeout=10)
        resp.raise_for_status()
        logger.info("Dispatched %d alerts to webhook.", len(alerts))
        return True
    except Exception as exc:
        logger.warning("Webhook notification failed (non-blocking): %s", exc)
        return False


def evaluate_and_persist_alerts(
    execution_date: str,
    config: PipelineConfig | None = None,
) -> int:
    """Evaluate alert conditions on the latest Gold snapshot up to execution_date."""
    cfg = config or load_config()
    ref_date = date.fromisoformat(execution_date[:10])

    with get_dw_connection(cfg.db) as conn:
        latest_rows = fetch_all_dicts(
            conn,
            """
            SELECT DISTINCT ON (ticker)
                ticker,
                trade_date,
                close_price,
                daily_return_pct,
                rsi_14,
                bb_upper,
                bb_lower
            FROM gold.technical_indicators
            WHERE trade_date <= %s
            ORDER BY ticker, trade_date DESC
            """,
            (ref_date,),
        )

        if not latest_rows:
            logger.info("No Gold indicators available up to %s for alert evaluation.", ref_date)
            return 0

        latest_df = pd.DataFrame(latest_rows)
        alerts = evaluate_alert_rules(
            latest_df,
            rsi_overbought=cfg.rsi_overbought,
            rsi_oversold=cfg.rsi_oversold,
            daily_move_pct=cfg.daily_move_alert_pct,
        )

        if not alerts:
            logger.info("No market alerts triggered for snapshot up to %s.", ref_date)
            return 0

        # Reexecucoes nao reenviam ao webhook alertas ja notificados
        already_sent = {
            (r["ticker"], r["trade_date"], r["alert_type"])
            for r in fetch_all_dicts(
                conn,
                "SELECT ticker, trade_date, alert_type FROM monitoring.market_alerts WHERE notified",
            )
        }
        pending = [a for a in alerts if (a.ticker, a.trade_date, a.alert_type) not in already_sent]
        notified = _dispatch_webhook(cfg.alert_webhook_url, pending)
        rows = [
            (
                a.ticker,
                a.trade_date,
                a.alert_type,
                a.severity,
                a.metric_value,
                a.threshold_value,
                a.message,
                notified and a in pending,
            )
            for a in alerts
        ]
        persisted = bulk_upsert(conn, ALERTS_UPSERT_SQL, rows)

    for a in alerts:
        logger.warning("ALERT [%s] %s", a.severity, a.message)

    logger.info("Persisted %d idempotent alerts in monitoring.market_alerts.", persisted)
    return persisted
