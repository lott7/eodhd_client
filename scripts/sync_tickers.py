"""Manual/infrequent CLI: sync the NYSE/NASDAQ ticker universe.

Costs 2 of the free tier's 20 daily EODHD API calls (one per exchange) —
run this manually/occasionally, not automatically alongside run_ingest.py's
daily run. After running, review MarketLab.us_tickers and flip
`selected = 1` for the symbols you want tracked (see README.md).
"""

from __future__ import annotations

from util.db.connection import get_engine

from eodhd_client.client import EodhdClient
from eodhd_client.config import load_config
from eodhd_client.tickers import sync_tickers


def main() -> None:
    config = load_config()
    client = EodhdClient(api_token=config["api_token"])
    engine = get_engine()

    df = sync_tickers(engine, client)
    print(f"Synced {len(df)} NYSE/NASDAQ common-stock tickers into MarketLab.us_tickers")


if __name__ == "__main__":
    main()
