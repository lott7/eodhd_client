"""CLI: run one EOD price ingest pass for active symbols.

By default it processes all non-delisted rows in MarketLab.us_tickers.
Pass `--symbols` for an ad-hoc subset.
"""

from __future__ import annotations

import argparse

from util.db import get_sql_engine

from eodhd_client.client import EodhdClient
from eodhd_client.config import get_logger, load_config
from eodhd_client.ingest import run_ingest
from eodhd_client.paths import CHECKPOINT_PATH, RATE_LIMIT_PATH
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
    args = parser.parse_args()

    config = load_config()
    client = EodhdClient(api_token=config["api_token"])
    engine = get_sql_engine()
    rate_limiter = RateLimiter(RATE_LIMIT_PATH, daily_budget=23)

    summary = run_ingest(
        engine,
        client,
        CHECKPOINT_PATH,
        rate_limiter,
        symbols=_parse_symbols(args.symbols),
    )
    logger.info("Ingest run summary: %s", summary)


if __name__ == "__main__":
    main()
