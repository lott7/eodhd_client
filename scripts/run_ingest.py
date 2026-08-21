"""CLI: run one EOD price ingest pass for active symbols.

By default it processes all non-delisted rows in MarketLab.us_tickers.
Pass `--symbols` for an ad-hoc subset.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from util.db import get_engine

from eodhd_client.client import EodhdClient
from eodhd_client.config import get_logger, load_config
from eodhd_client.ingest import run_ingest
from eodhd_client.rate_limiter import RateLimiter

STATE_DIR = Path(__file__).resolve().parent.parent / "_data" / "state"
CHECKPOINT_PATH = STATE_DIR / "ingest_checkpoint.json"
RATE_LIMIT_PATH = STATE_DIR / "rate_limit.json"
logger = get_logger()


def _parse_symbols(value: str | None) -> list[str] | None:
    if value is None:
        return None
    symbols = [symbol.strip() for symbol in value.split(",") if symbol.strip()]
    return symbols or None


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", type=str, default=None)
    args = parser.parse_args()

    config = load_config()
    client = EodhdClient(api_token=config["api_token"])
    engine = get_engine()
    rate_limiter = RateLimiter(RATE_LIMIT_PATH, daily_budget=23)

    summary = run_ingest(
        engine,
        client,
        CHECKPOINT_PATH,
        rate_limiter,
        symbols=None,  # _parse_symbols(args.symbols),
    )
    logger.info("Ingest run summary: %s", summary)


if __name__ == "__main__":
    main()
