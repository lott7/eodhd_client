"""CLI: run one EOD price ingest pass for currently-selected symbols.

Only processes symbols flagged `selected = 1` in MarketLab.us_tickers (see
sync_tickers.py). Runnable manually, or later via Windows Task Scheduler
for a daily run once the workflow is trusted.
"""

from __future__ import annotations

from pathlib import Path

from util.db.connection import get_engine

from eodhd_client.client import EodhdClient
from eodhd_client.config import load_config
from eodhd_client.ingest import run_ingest
from eodhd_client.rate_limiter import RateLimiter

STATE_DIR = Path(__file__).resolve().parent.parent / "data" / "state"
CHECKPOINT_PATH = STATE_DIR / "ingest_checkpoint.json"
RATE_LIMIT_PATH = STATE_DIR / "rate_limit.json"


def main() -> None:
    config = load_config()
    client = EodhdClient(api_token=config["api_token"])
    engine = get_engine()
    rate_limiter = RateLimiter(RATE_LIMIT_PATH, daily_budget=20)

    summary = run_ingest(engine, client, CHECKPOINT_PATH, rate_limiter)
    print(f"Ingest run summary: {summary}")


if __name__ == "__main__":
    main()
