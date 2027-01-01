from __future__ import annotations

import datetime as dt
from functools import partial
from unittest.mock import MagicMock

import pandas as pd
import pytest
from sqlalchemy import (
    Boolean,
    Column,
    Date,
    DateTime,
    MetaData,
    String,
    Table,
    create_engine,
    select,
)
from sqlalchemy.dialects.sqlite import insert
from sqlalchemy.engine import Connection
from util.db import UsEquitiesIngestStatusTable

from eodhd_client.client import EodhdApiError
from eodhd_client.ingest import run_ingest


def test_database_ingest_resumes_and_defers_empty_and_failed_symbols(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = create_engine("sqlite://")
    metadata = MetaData()
    prices = Table(
        "prices",
        metadata,
        Column("symbol", String, primary_key=True),
        Column("exchange", String, primary_key=True),
        Column("date", Date, primary_key=True),
    )
    statuses = Table(
        "statuses",
        metadata,
        Column("symbol", String, primary_key=True),
        Column("exchange", String, primary_key=True),
        Column("start_date", Date),
        Column("end_date", Date),
        Column("delisted", Boolean, nullable=False),
        Column("last_trading_date", Date),
        Column("history_checked_from", Date),
        Column("history_checked_to", Date),
        Column("history_result", String),
        Column("last_attempted_at", DateTime),
        Column("last_error", String),
    )
    metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(
            prices.insert().values(symbol="ERROR", exchange="NYSE", date=dt.date(2001, 1, 2))
        )
    symbols = ["EMPTY", "GOOD", "ERROR"]

    class Tickers:
        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        def read(self) -> pd.DataFrame:
            return pd.DataFrame(
                [
                    {"symbol": symbol, "exchange": "NYSE", "delisted": symbol == "EMPTY"}
                    for symbol in symbols
                ]
            )

    class Equities:
        table = prices

        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        def upsert(self, df: pd.DataFrame, connection: Connection) -> None:
            rows = df[["symbol", "exchange", "date"]].to_dict("records")
            connection.execute(insert(prices).values(rows).on_conflict_do_nothing())

    class Status:
        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        def read(self) -> pd.DataFrame:
            with engine.connect() as conn:
                return pd.DataFrame(conn.execute(select(statuses)).mappings().all())

        def upsert(self, df: pd.DataFrame, connection: Connection) -> None:
            row = {
                column.name: df.iloc[0][column.name]
                for column in statuses.columns
                if column.name in df
            }
            statement = insert(statuses).values(**row)
            connection.execute(
                statement.on_conflict_do_update(
                    index_elements=["symbol", "exchange"],
                    set_={
                        key: statement.excluded[key]
                        for key in row
                        if key not in ("symbol", "exchange")
                    },
                )
            )

    monkeypatch.setattr("eodhd_client.ingest.UsTickersTable", Tickers)
    monkeypatch.setattr("eodhd_client.ingest.UsEquitiesTable", Equities)
    monkeypatch.setattr("eodhd_client.ingest.UsEquitiesIngestStatusTable", Status)

    client = MagicMock()
    row = {
        "date": "2000-01-03",
        "open": 1,
        "high": 1,
        "low": 1,
        "close": 1,
        "adjusted_close": 1,
        "volume": 1,
    }

    def get_prices(symbol: str, **kwargs: object) -> list[dict[str, object]]:
        if symbol == "ERROR":
            raise EodhdApiError("API failure")
        return [] if symbol == "EMPTY" else [row]

    client.get_eod_prices.side_effect = get_prices
    limiter = MagicMock()
    limiter.remaining_calls.return_value = 10
    ingest = partial(
        run_ingest,
        engine=engine,
        client=client,
        rate_limiter=limiter,
        start=dt.date(1999, 12, 1),
        end=dt.date(2026, 12, 1),
        full_history=True,
    )
    assert ingest() == {"attempted": 3, "succeeded": 2, "failed": 1}
    with engine.connect() as conn:
        saved = {row["symbol"]: row for row in conn.execute(select(statuses)).mappings()}
    assert saved["EMPTY"]["start_date"] is None
    assert saved["EMPTY"]["end_date"] is None
    assert saved["EMPTY"]["history_result"] == "no_data"
    assert saved["EMPTY"]["delisted"] is True
    assert saved["ERROR"]["last_error"] == "API failure"
    assert saved["ERROR"]["start_date"] == dt.date(2001, 1, 2)
    assert saved["GOOD"]["start_date"] == dt.date(2000, 1, 3)
    assert client.get_eod_prices.call_args_list[0].kwargs["from_"] is None
    client.reset_mock()
    assert ingest() == {"attempted": 0, "succeeded": 0, "failed": 0}
    client.get_eod_prices.assert_not_called()

    with engine.begin() as conn:
        conn.execute(
            statuses.update()
            .where(statuses.c.symbol == "EMPTY")
            .values(
                last_attempted_at=(
                    dt.datetime.now(dt.UTC).replace(tzinfo=None) - dt.timedelta(days=1)
                )
            )
        )
    symbols.append("NEW")
    limiter.remaining_calls.return_value = 1
    assert ingest() == {"attempted": 1, "succeeded": 1, "failed": 0}
    assert client.get_eod_prices.call_args.args[0] == "NEW"
    client.reset_mock()
    assert ingest() == {"attempted": 1, "succeeded": 1, "failed": 0}
    assert client.get_eod_prices.call_args.args[0] == "EMPTY"
    client.reset_mock()
    limiter.remaining_calls.return_value = 10
    assert ingest(force=True) == {"attempted": 4, "succeeded": 3, "failed": 1}
    assert [entry.args[0] for entry in client.get_eod_prices.call_args_list] == symbols


def test_nullable_no_data_status_passes_real_table_validation() -> None:
    table = UsEquitiesIngestStatusTable(create_engine("sqlite://"))
    batch = table._stamp_and_validate(
        pd.DataFrame(
            [
                {
                    "symbol": "EMPTY",
                    "exchange": "NYSE",
                    "start_date": None,
                    "end_date": None,
                    "delisted": False,
                    "history_checked_from": dt.date(1999, 12, 1),
                    "history_checked_to": dt.date(2026, 12, 1),
                    "history_result": "no_data",
                    "last_attempted_at": dt.datetime(2026, 12, 1),
                    "last_error": None,
                }
            ]
        )
    )
    assert batch.rows[0]["start_date"] is None
    assert batch.rows[0]["end_date"] is None
    assert batch.rows[0]["history_result"] == "no_data"
