from __future__ import annotations

from typing import Any

import pandas as pd
from sqlalchemy.engine import Engine
from util.db import UsTickersTable

from .client import EodhdClient

# Fetched as two separate exchange-code calls (not the unified 'US' code)
# so ticker metadata is scoped exactly to NYSE + NASDAQ.
_EXCHANGES = ("NYSE", "NASDAQ")


def _fetch_tickers_df(client: EodhdClient) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for exchange_code in _EXCHANGES:
        for row in client.get_exchange_tickers(exchange_code, type_="common_stock"):
            rows.append(
                {
                    "symbol": row["Code"],
                    "exchange": exchange_code,
                    "name": row.get("Name") or "",
                    "country": row.get("Country") or "",
                    "currency": row.get("Currency") or "",
                    "type": row.get("Type") or "",
                    "isin": row.get("Isin") or None,
                }
            )
    return pd.DataFrame(rows)


def sync_tickers(engine: Engine, client: EodhdClient, schema: str | None = None) -> pd.DataFrame:
    """Pull NYSE + NASDAQ common-stock tickers and upsert into us_tickers.

    Preserves each existing row's `selected` (manual curation) flag across
    re-syncs instead of overwriting it back to the default False — this
    is what lets the user re-run ticker-list sync without losing which
    symbols they've already flagged for ingest.
    """
    table = UsTickersTable(engine, schema=schema, create_if_missing=True)
    df = _fetch_tickers_df(client)
    df["selected"] = False

    existing_selected = {(row["symbol"], row["exchange"]): row["selected"] for row in table.read()}
    if existing_selected:
        keys = list(zip(df["symbol"], df["exchange"], strict=True))
        df["selected"] = [existing_selected.get(key, False) for key in keys]

    table.upsert(df)
    return df
