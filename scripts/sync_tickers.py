"""Manual/infrequent CLI: sync the NYSE/NASDAQ ticker universe.

Costs 4 of the free tier's 20 daily EODHD API calls (active + delisted for
each exchange). Run this manually/occasionally, not automatically alongside
run_ingest.py's daily run.
"""

from __future__ import annotations

from util.db import get_sql_engine

from eodhd_client.client import EodhdClient
from eodhd_client.config import get_logger, load_config
from eodhd_client.tickers import sync_tickers

logger = get_logger()


def main() -> None:
    """Synchronize the curated ticker universe."""
    config = load_config()
    client = EodhdClient(api_token=config["api_token"])
    engine = get_sql_engine()

    df = sync_tickers(engine, client)
    logger.info(
        "Synced %d NYSE/NASDAQ common-stock tickers into MarketLab.us_tickers",
        len(df),
    )


if __name__ == "__main__":
    main()
