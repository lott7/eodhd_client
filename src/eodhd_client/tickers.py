"""Synchronize the curated NYSE and NASDAQ ticker universe."""

from __future__ import annotations

from typing import Any

import pandas as pd
from sqlalchemy.engine import Engine
from util.db import UsTickersTable

from .client import EodhdClient
from .config import get_logger

# Scoped to NYSE and NASDAQ by fetching each exchange code separately
# instead of the unified 'US' code.
_EXCHANGES = ("NYSE", "NASDAQ")
logger = get_logger()


def _fetch_tickers_df(client: EodhdClient, delisted: bool) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for exchange_code in _EXCHANGES:
        for row in client.get_exchange_tickers(
            exchange_code, type_="common_stock", delisted=delisted
        ):
            rows.append(
                {
                    "symbol": row["Code"],
                    "exchange": exchange_code,
                    "name": row.get("Name") or "",
                    "country": row.get("Country") or "",
                    "currency": row.get("Currency") or "",
                    "type": row.get("Type") or "",
                    "isin": row.get("Isin") or None,
                    "delisted": True if delisted else None,
                }
            )
    return pd.DataFrame(rows)


def sync_tickers(engine: Engine, client: EodhdClient, schema: str | None = None) -> pd.DataFrame:
    """Pull NYSE and NASDAQ common-stock tickers, including delisted rows.

    The active and delisted calls cost four EODHD API requests in total across
    NYSE and NASDAQ. Delisted rows keep `delisted=True` and active rows keep
    `delisted=None`. Rows duplicated across the two sets are logged, and the last one wins.

    Args:
        engine: Database engine holding the tickers table.
        client: API client used for the ticker requests.
        schema: Database schema of the tickers table. None uses the default schema.

    Returns:
        The deduplicated ticker rows that were upserted.
    """
    table = UsTickersTable(engine, schema=schema, create_if_missing=True)
    active_df = _fetch_tickers_df(client, delisted=False)
    delisted_df = _fetch_tickers_df(client, delisted=True)
    df = pd.concat([delisted_df, active_df], ignore_index=True)

    if not df.empty:
        duplicate_mask = df.duplicated(subset=["symbol", "exchange"], keep=False)
        if duplicate_mask.any():
            duplicate_keys = (
                df.loc[duplicate_mask, ["symbol", "exchange"]]
                .drop_duplicates()
                .to_dict(orient="records")
            )
            logger.warning(
                "Dropping %d duplicate ticker row(s) for symbol/exchange pairs: %s",
                int(duplicate_mask.sum()),
                duplicate_keys,
            )
        df = df.drop_duplicates(subset=["symbol", "exchange"], keep="last")

    table.upsert(df)
    return df
