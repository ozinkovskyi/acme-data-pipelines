"""Helpers used inside PythonOperator tasks."""
from __future__ import annotations

import os
import logging

import httpx

logger = logging.getLogger(__name__)

SLACK_WEBHOOK = os.getenv("FINANCE_SLACK_WEBHOOK", "")


def maybe_alert_finance(ds: str) -> None:
    """
    Compare yesterday's revenue to 7-day rolling avg. If outside +/- 25%, alert.
    Uses the Snowflake hook indirectly via a lookup endpoint.
    """
    # Stub implementation — real impl issues a Snowflake query.
    deviation = _fetch_revenue_deviation(ds)
    if abs(deviation) > 0.25:
        _post_to_slack(
            f":warning: Daily revenue for {ds} deviates {deviation:.0%} from 7-day avg. "
            f"<https://app.acmeworkflow.example/finance/daily/{ds}|Open dashboard>",
        )
    else:
        logger.info("revenue within expected band for %s (dev=%.1f%%)", ds, deviation * 100)


def _fetch_revenue_deviation(_ds: str) -> float:
    # Stub. Real impl: SELECT (today_revenue - avg_7d) / avg_7d FROM ...
    return 0.0


def _post_to_slack(text: str) -> None:
    if not SLACK_WEBHOOK:
        logger.warning("no SLACK_WEBHOOK configured; would have posted: %s", text)
        return
    httpx.post(SLACK_WEBHOOK, json={"text": text}, timeout=10.0).raise_for_status()
