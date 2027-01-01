"""CLI: run one EOD price ingest pass for active symbols.

By default it processes all non-delisted rows in MarketLab.us_tickers.
Pass `--symbols` for an ad-hoc subset.
"""

from __future__ import annotations

import argparse
import datetime

from util.db import get_sql_engine

from eodhd_client.client import EodhdClient
from eodhd_client.config import get_logger, load_config
from eodhd_client.ingest import run_ingest
from eodhd_client.paths import RATE_LIMIT_PATH
from eodhd_client.rate_limiter import RateLimiter

logger = get_logger()


def _parse_symbols(value: str | None) -> list[str] | None:
    if value is None:
        return None
    symbols = [symbol.strip() for symbol in value.split(",") if symbol.strip()]
    return symbols or None


def main() -> None:
    """Run an ingest pass for the requested symbols."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", type=str, default=None)
    parser.add_argument("--force", action="store_true", help="Pull every tracked symbol again")
    args = parser.parse_args()

    config = load_config()
    client = EodhdClient(api_token=config["api_token"])
    engine = get_sql_engine()
    rate_limiter = RateLimiter(RATE_LIMIT_PATH, daily_budget=30000)

    summary = run_ingest(
        engine,
        client,
        rate_limiter,
        symbols=None,  # _parse_symbols(args.symbols),
        start=datetime.date(1999, 12, 1),
        end=datetime.date.today(),
        force=True,  # args.force,
        full_history=True,
    )
    logger.info("Ingest run summary: %s", summary)


if __name__ == "__main__":
    main()
