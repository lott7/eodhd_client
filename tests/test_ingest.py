from __future__ import annotations

import datetime as dt
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pandas as pd
import pytest
import requests
from sqlalchemy import Column, Date, MetaData, String, Table, create_engine
from util.db import UsEquitiesIngestStatusTable, UsEquitiesTable

from eodhd_client.client import EodhdApiError, EodhdClient
from eodhd_client.ingest import (
    IngestCheckpoint,
    _pull_history_symbol,
    pull_symbol,
    reset_ingest_state,
    run_ingest,
)


def _selected_rows(symbols: list[str]) -> pd.DataFrame:
    return pd.DataFrame(
        [{"symbol": symbol, "exchange": "NYSE", "delisted": None} for symbol in symbols]
    )


def _selected_rows_with_false_delisted(symbols: list[str]) -> pd.DataFrame:
    return pd.DataFrame(
        [{"symbol": symbol, "exchange": "NYSE", "delisted": False} for symbol in symbols]
    )


def _status_rows(rows: list[dict[str, object]]) -> pd.DataFrame:
    return pd.DataFrame(rows)


def _eod_rows() -> list[dict[str, object]]:
    return [
        {
            "date": "2026-07-01",
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "adjusted_close": 1.5,
            "volume": 100,
        }
    ]


def test_pull_symbol_supports_ad_hoc_single_symbol_usage() -> None:
    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()

    outcome = pull_symbol(
        client=client,
        symbol="AAPL",
        exchange="NYSE",
        start=dt.date(2026, 7, 1),
        end=dt.date(2026, 7, 31),
    )

    assert outcome.succeeded is True
    assert outcome.error is None
    assert outcome.equities_df is not None
    assert list(outcome.equities_df["symbol"]) == ["AAPL"]
    assert outcome.status_row == {
        "symbol": "AAPL",
        "exchange": "NYSE",
        "start_date": dt.date(2026, 7, 1),
        "end_date": dt.date(2026, 7, 1),
        "delisted": None,
        "last_trading_date": None,
    }
    client.get_eod_prices.assert_called_once_with(
        "AAPL",
        exchange="NYSE",
        from_="2026-07-01",
        to="2026-07-31",
    )


@patch("eodhd_client.client.requests.Session.get")
def test_pull_symbol_requests_eodhd_us_symbol(mock_get: MagicMock) -> None:
    mock_get.return_value.status_code = 200
    mock_get.return_value.json.return_value = _eod_rows()

    outcome = pull_symbol(
        EodhdClient(api_token="test-token"),
        symbol="aapl",
        exchange="NASDAQ",
        start=dt.date(2026, 7, 1),
    )

    assert outcome.succeeded is True
    assert outcome.equities_df is not None
    assert mock_get.call_args.args[0].endswith("eod/AAPL.US")
    assert mock_get.call_args.kwargs["params"]["from"] == "2026-07-01"


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_processes_pending_symbols_within_budget(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [
            {"symbol": "AAPL", "exchange": "NYSE", "delisted": None},
            {"symbol": "IBM", "exchange": "NYSE", "delisted": True},
            {"symbol": "MSFT", "exchange": "NASDAQ", "delisted": None},
        ]
    )
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame(
        columns=["symbol", "exchange", "start_date", "end_date", "delisted"]
    )

    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()

    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 3

    checkpoint_path = tmp_path / "checkpoint.json"
    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
    )

    assert summary == {"attempted": 3, "succeeded": 3, "failed": 0}
    assert mock_equities_cls.return_value.upsert.call_count == 3
    assert all(
        len(call.args[0]) == 1 for call in mock_equities_cls.return_value.upsert.call_args_list
    )
    assert client.get_eod_prices.call_args_list[1].args[0] == "IBM"
    assert mock_status_cls.return_value.upsert.call_count == 3
    assert all(
        len(call.args[0]) == 1 for call in mock_status_cls.return_value.upsert.call_args_list
    )


@pytest.mark.parametrize("budget", [1, 2])
@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_force_refreshes_done_and_delisted_symbols(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
    budget: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save(
        {
            "AAPL": {"status": "done"},
            "OLD": {"status": "error"},
        }
    )
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL", "OLD"])
    mock_equities_cls.return_value = MagicMock()
    status_table = mock_status_cls.return_value
    status_table.read.return_value = _status_rows(
        [
            {
                "symbol": symbol,
                "exchange": "NYSE",
                "start_date": dt.date(2026, 1, 1),
                "end_date": dt.date(2026, 12, 1),
                "delisted": delisted,
            }
            for symbol, delisted in [("AAPL", None), ("OLD", True)]
        ]
    )
    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = budget

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        start=dt.date(2026, 9, 1),
        end=dt.date(2026, 12, 1),
        force=True,
    )

    assert summary == {"attempted": budget, "succeeded": budget, "failed": 0}
    expected_calls = [
        call("AAPL", exchange="NYSE", from_="2026-09-01", to="2026-12-01"),
        call("OLD", exchange="NYSE", from_="2026-09-01", to="2026-12-01"),
    ]
    assert client.get_eod_prices.call_args_list == expected_calls[:budget]
    if budget == 2:
        assert status_table.upsert.call_args_list[1].args[0].iloc[0]["delisted"]
    else:
        assert "Daily call budget: only 1 of 2 symbols can be attempted" in caplog.text


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_marks_errors_and_continues(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL"])
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame()

    client = MagicMock()
    client.get_eod_prices.side_effect = EodhdApiError("boom")

    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    checkpoint_path = tmp_path / "checkpoint.json"
    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
    )

    assert summary == {"attempted": 1, "succeeded": 0, "failed": 1}
    rate_limiter.record_calls.assert_called_once_with(1)
    state = IngestCheckpoint(checkpoint_path).load()
    assert state["AAPL"]["status"] == "error"


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_full_history_skips_recorded_errors_unless_forced(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL"])
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame()

    client = MagicMock()
    client.get_eod_prices.side_effect = [EodhdApiError("boom"), _eod_rows()]
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5
    engine = MagicMock()
    checkpoint_path = tmp_path / "checkpoint.json"
    first_summary = run_ingest(
        engine=engine,
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        start=dt.date(1999, 12, 1),
        end=dt.date(2026, 12, 1),
        full_history=True,
    )
    state = IngestCheckpoint(checkpoint_path).load()
    second_summary = run_ingest(
        engine=engine,
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        start=dt.date(1999, 12, 1),
        end=dt.date(2026, 12, 1),
        full_history=True,
    )
    forced_summary = run_ingest(
        engine=engine,
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        start=dt.date(1999, 12, 1),
        end=dt.date(2026, 12, 1),
        force=True,
        full_history=True,
    )

    assert first_summary == {"attempted": 1, "succeeded": 0, "failed": 1}
    assert state["AAPL"]["status"] == "error"
    assert state["AAPL"]["error"] == "boom"
    assert second_summary == {"attempted": 0, "succeeded": 0, "failed": 0}
    assert forced_summary == {"attempted": 1, "succeeded": 1, "failed": 0}
    assert client.get_eod_prices.call_count == 2


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_full_history_stops_on_connection_error_and_preserves_checkpoint(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL", "MSFT", "GOOG"])
    mock_status_cls.return_value.read.return_value = pd.DataFrame()
    mock_equities_cls.return_value = MagicMock()
    client = MagicMock()
    client.get_eod_prices.side_effect = [_eod_rows(), requests.ConnectionError("DNS unavailable")]
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5
    checkpoint_path = tmp_path / "checkpoint.json"

    with pytest.raises(requests.ConnectionError, match="DNS unavailable"):
        run_ingest(
            engine=MagicMock(),
            client=client,
            checkpoint_path=checkpoint_path,
            rate_limiter=rate_limiter,
            start=dt.date(1999, 12, 1),
            end=dt.date(2026, 12, 1),
            full_history=True,
        )

    state = IngestCheckpoint(checkpoint_path).load()
    assert state["AAPL"]["status"] == "done"
    assert state["MSFT"]["status"] == "pending"
    assert state["GOOG"]["status"] == "pending"
    assert client.get_eod_prices.call_count == 2


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_preserves_earlier_checkpoint_progress_when_a_later_symbol_db_write_fails(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL", "MSFT"])
    mock_equities_cls.return_value = MagicMock()
    status_table = MagicMock()
    status_table.read.return_value = pd.DataFrame()
    status_table.upsert.side_effect = [None, RuntimeError("db boom")]
    mock_status_cls.return_value = status_table

    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 2

    with pytest.raises(RuntimeError, match="db boom"):
        run_ingest(
            engine=MagicMock(),
            client=client,
            checkpoint_path=checkpoint_path,
            rate_limiter=rate_limiter,
        )

    state = IngestCheckpoint(checkpoint_path).load()
    assert state["AAPL"]["status"] == "done"
    assert state["MSFT"]["status"] == "pending"
    assert mock_equities_cls.return_value.upsert.call_count == 2
    assert status_table.upsert.call_count == 2


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_checkpoint_drops_unlisted_symbols(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save(
        {
            "AAPL": {"status": "done", "last_attempted_at": None},
            "OLD": {"status": "pending", "last_attempted_at": None},
        }
    )
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL"])
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame()

    client = MagicMock()
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 0

    run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
    )

    state = IngestCheckpoint(checkpoint_path).load()
    assert "OLD" not in state
    assert "AAPL" in state


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_subset_ingest_preserves_other_checkpoint_entries(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    previous = {"status": "done", "last_attempted_at": "previous"}
    IngestCheckpoint(checkpoint_path).save({"MSFT": previous})
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL", "MSFT"])
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame()
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 0

    run_ingest(
        engine=MagicMock(),
        client=MagicMock(),
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        symbols=[("AAPL", "NYSE")],
    )

    state = IngestCheckpoint(checkpoint_path).load()
    assert state["MSFT"] == previous
    assert state["AAPL"]["status"] == "pending"


@pytest.mark.parametrize("existing_price", [False, True])
@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_delisted_backfill_replaces_placeholder_coverage(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
    existing_price: bool,
) -> None:
    engine = create_engine("sqlite://")
    prices = Table(
        "prices",
        MetaData(),
        Column("symbol", String),
        Column("exchange", String),
        Column("date", Date),
    )
    prices.create(engine)
    with engine.begin() as conn:
        conn.execute(
            prices.insert(),
            [{"symbol": "OTHER", "exchange": "NYSE", "date": dt.date(1980, 1, 1)}],
        )
        if existing_price:
            conn.execute(
                prices.insert(),
                [{"symbol": "AAB", "exchange": "NYSE", "date": dt.date(1998, 1, 2)}],
            )
    equities = mock_equities_cls.return_value
    equities.table = prices
    equities.upsert.side_effect = lambda df, connection: connection.execute(
        prices.insert(), df[["symbol", "exchange", "date"]].to_dict("records")
    )
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [{"symbol": "AAB", "exchange": "NYSE", "delisted": True}]
    )
    status_table = mock_status_cls.return_value
    status_table.read.return_value = _status_rows(
        [
            {
                "symbol": "AAB",
                "exchange": "NYSE",
                "start_date": dt.date(2026, 9, 3),
                "end_date": dt.date(2026, 9, 3),
                "delisted": True,
            }
        ]
    )
    client = MagicMock()
    client.get_eod_prices.return_value = [{**_eod_rows()[0], "date": "1999-04-05"}]
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 1

    run_ingest(
        engine=engine,
        client=client,
        checkpoint_path=tmp_path / "checkpoint.json",
        rate_limiter=rate_limiter,
        symbols=[("AAB", "NYSE")],
        force=True,
    )

    row = status_table.upsert.call_args.args[0].iloc[0]
    assert row["start_date"] == (
        dt.date(1998, 1, 2) if existing_price else dt.date(1999, 4, 5)
    )
    assert row["end_date"] == dt.date(1999, 4, 5)


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_treats_false_delisted_as_active(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = _selected_rows_with_false_delisted(["AAPL"])
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame()

    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()

    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 1

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=tmp_path / "checkpoint.json",
        rate_limiter=rate_limiter,
    )

    assert summary == {"attempted": 1, "succeeded": 1, "failed": 0}


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_saves_checkpoint_after_each_successful_symbol(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL", "MSFT"])
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame()

    client = MagicMock()

    def _get_eod_prices(
        symbol: str, exchange: str, from_: str | None = None, to: str | None = None
    ) -> list[dict[str, object]]:
        state = IngestCheckpoint(checkpoint_path).load()
        if symbol == "MSFT":
            assert state["AAPL"]["status"] == "done"
        return _eod_rows()

    client.get_eod_prices.side_effect = _get_eod_prices
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 2

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
    )

    assert summary == {"attempted": 2, "succeeded": 2, "failed": 0}


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_filters_requested_symbols_and_updates_status_range(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [
            {"symbol": "AAPL", "exchange": "NYSE", "delisted": None},
            {"symbol": "MSFT", "exchange": "NASDAQ", "delisted": None},
        ]
    )
    mock_equities_cls.return_value = MagicMock()
    status_table = MagicMock()
    status_table.read.return_value = _status_rows(
        [
            {
                "symbol": "AAPL",
                "exchange": "NYSE",
                "start_date": dt.date(2026, 7, 2),
                "end_date": dt.date(2026, 7, 10),
                "delisted": None,
            }
        ]
    )
    mock_status_cls.return_value = status_table

    client = MagicMock()
    client.get_eod_prices.return_value = [
        {
            "date": "2026-07-01",
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "adjusted_close": 1.5,
            "volume": 100,
        },
        {
            "date": "2026-07-15",
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "adjusted_close": 1.5,
            "volume": 100,
        },
    ]
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        symbols=[("AAPL", "NYSE")],
    )

    assert summary == {"attempted": 1, "succeeded": 1, "failed": 0}


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_does_not_refetch_when_end_date_is_already_covered(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save({"AAM": {"status": "done", "last_attempted_at": "x"}})
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [{"symbol": "AAM", "exchange": "NYSE", "delisted": None}]
    )
    mock_equities_cls.return_value = MagicMock()
    status_table = MagicMock()
    status_table.read.return_value = _status_rows(
        [
            {
                "symbol": "AAM",
                "exchange": "NYSE",
                "start_date": dt.date(2025, 8, 20),
                "end_date": dt.date(2026, 8, 7),
                "delisted": None,
            }
        ]
    )
    mock_status_cls.return_value = status_table

    client = MagicMock()
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        symbols=[("AAM", "NYSE")],
        start=dt.date(1999, 12, 1),
        end=dt.date(2026, 8, 7),
    )

    assert summary == {"attempted": 0, "succeeded": 0, "failed": 0}
    client.get_eod_prices.assert_not_called()


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_delisted_symbol_with_recorded_status_is_never_pulled_again(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save(
        {"AAPL": {"status": "pending", "last_attempted_at": None}}
    )
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [{"symbol": "AAPL", "exchange": "NYSE", "delisted": None}]
    )
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = _status_rows(
        [
            {
                "symbol": "AAPL",
                "exchange": "NYSE",
                "start_date": dt.date(2026, 1, 1),
                "end_date": dt.date(2026, 8, 1),
                "delisted": True,
            }
        ]
    )

    client = MagicMock()
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        start=dt.date(2026, 1, 1),
        end=dt.date(2026, 8, 1),
    )

    assert summary == {"attempted": 0, "succeeded": 0, "failed": 0}
    client.get_eod_prices.assert_not_called()


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_newly_delisted_symbol_forces_one_final_pull(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save({"AAPL": {"status": "done", "last_attempted_at": "x"}})
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [{"symbol": "AAPL", "exchange": "NYSE", "delisted": True}]
    )
    mock_equities_cls.return_value = MagicMock()
    status_table = MagicMock()
    status_table.read.return_value = _status_rows(
        [
            {
                "symbol": "AAPL",
                "exchange": "NYSE",
                "start_date": dt.date(2026, 1, 1),
                "end_date": dt.date(2026, 7, 1),
                "delisted": None,
            }
        ]
    )
    mock_status_cls.return_value = status_table

    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
    )

    assert summary == {"attempted": 1, "succeeded": 1, "failed": 0}
    status_df = status_table.upsert.call_args.args[0]
    assert bool(status_df.iloc[0]["delisted"]) is True


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_newly_delisted_symbol_with_no_price_history_is_still_marked_done(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save({"AAPL": {"status": "done", "last_attempted_at": "x"}})
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [{"symbol": "AAPL", "exchange": "NYSE", "delisted": True}]
    )
    mock_equities_cls.return_value = MagicMock()
    status_table = MagicMock()
    status_table.read.return_value = pd.DataFrame(
        columns=["symbol", "exchange", "start_date", "end_date", "delisted"]
    )
    mock_status_cls.return_value = status_table

    client = MagicMock()
    client.get_eod_prices.return_value = []
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
    )

    assert summary == {"attempted": 1, "succeeded": 1, "failed": 0}
    assert "EODHD returned no price rows for AAPL (NYSE)" in caplog.text
    assert status_table.upsert.call_count == 1
    status_df = status_table.upsert.call_args.args[0]
    assert bool(status_df.iloc[0]["delisted"]) is True

    # A second pass must not re-select this symbol (status row now permanent).
    status_table.upsert.reset_mock()
    status_table.read.return_value = status_df
    client.get_eod_prices.reset_mock()

    run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
    )

    client.get_eod_prices.assert_not_called()


def test_reset_ingest_state_requeues_all_symbols(tmp_path: Path) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save(
        {
            "AAPL": {"status": "done", "last_attempted_at": "x"},
            "IBM": {"status": "error", "last_attempted_at": "y"},
        }
    )

    reset_ingest_state(checkpoint_path)

    state = IngestCheckpoint(checkpoint_path).load()
    assert state["AAPL"]["status"] == "pending"
    assert state["IBM"]["status"] == "pending"


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_still_pulls_delisted_symbols(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [{"symbol": "OLDCO", "exchange": "NYSE", "delisted": True}]
    )
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame()

    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()

    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=tmp_path / "checkpoint.json",
        rate_limiter=rate_limiter,
    )

    assert summary == {"attempted": 1, "succeeded": 1, "failed": 0}


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_forwards_start_and_end_to_the_client(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL"])
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame()

    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()

    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 1

    run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=tmp_path / "checkpoint.json",
        rate_limiter=rate_limiter,
        start=dt.date(2026, 1, 1),
        end=dt.date(2026, 7, 1),
    )

    client.get_eod_prices.assert_called_once_with(
        "AAPL", exchange="NYSE", from_="2026-01-01", to="2026-07-01"
    )


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_skips_done_symbol_already_covering_requested_range(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save({"AAPL": {"status": "done", "last_attempted_at": "x"}})
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL"])
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame(
        [
            {
                "symbol": "AAPL",
                "exchange": "NYSE",
                "start_date": dt.date(2026, 1, 1),
                "end_date": dt.date(2026, 7, 1),
            }
        ]
    )

    client = MagicMock()
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        start=dt.date(2026, 3, 1),
        end=dt.date(2026, 6, 1),
    )

    assert summary == {"attempted": 0, "succeeded": 0, "failed": 0}
    client.get_eod_prices.assert_not_called()


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_refetches_done_symbol_when_range_extends_beyond_coverage(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save({"AAPL": {"status": "done", "last_attempted_at": "x"}})
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL"])
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame(
        [
            {
                "symbol": "AAPL",
                "exchange": "NYSE",
                "start_date": dt.date(2026, 1, 1),
                "end_date": dt.date(2026, 7, 1),
            }
        ]
    )

    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        end=dt.date(2026, 8, 1),
    )

    assert summary == {"attempted": 1, "succeeded": 1, "failed": 0}


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_run_ingest_refetches_done_symbol_when_start_moves_past_coverage_end(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save({"AAPL": {"status": "done", "last_attempted_at": "x"}})
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL"])
    mock_equities_cls.return_value = MagicMock()
    mock_status_cls.return_value.read.return_value = pd.DataFrame(
        [
            {
                "symbol": "AAPL",
                "exchange": "NYSE",
                "start_date": dt.date(2026, 1, 1),
                "end_date": dt.date(2026, 8, 7),
            }
        ]
    )

    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        start=dt.date(2026, 8, 8),
    )

    assert summary == {"attempted": 1, "succeeded": 1, "failed": 0}


@pytest.mark.parametrize(
    ("last_date", "stored"),
    [("1999-11-30", False), ("1999-12-01", True)],
)
@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_full_history_records_last_date_and_stores_only_requested_prices(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
    last_date: str,
    stored: bool,
) -> None:
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [{"symbol": "OLD", "exchange": "NYSE", "delisted": True}]
    )
    status_table = mock_status_cls.return_value
    status_table.read.return_value = pd.DataFrame()
    client = MagicMock()
    client.get_eod_prices.return_value = [
        {**_eod_rows()[0], "date": "1998-01-02"},
        {**_eod_rows()[0], "date": last_date},
    ]
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5
    kwargs = {
        "engine": MagicMock(),
        "client": client,
        "checkpoint_path": tmp_path / "checkpoint.json",
        "rate_limiter": rate_limiter,
        "start": dt.date(1999, 12, 1),
        "end": dt.date(2026, 12, 1),
        "full_history": True,
    }

    run_ingest(**kwargs)

    client.get_eod_prices.assert_called_once_with("OLD", exchange="NYSE", from_=None, to=None)
    status = status_table.upsert.call_args.args[0]
    assert status.iloc[0]["last_trading_date"] == dt.date.fromisoformat(last_date)
    assert status.iloc[0]["history_result"] == ("complete" if stored else "before_cutoff")
    if stored:
        prices = mock_equities_cls.return_value.upsert.call_args.args[0]
        assert prices["date"].tolist() == [dt.date(1999, 12, 1)]
    else:
        mock_equities_cls.return_value.upsert.assert_not_called()
    status_table.read.return_value = status
    client.get_eod_prices.reset_mock()
    run_ingest(**kwargs)
    client.get_eod_prices.assert_not_called()


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_full_history_active_ticker_backfills_once_then_fetches_new_dates(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL"])
    status_table = mock_status_cls.return_value
    status_table.read.return_value = pd.DataFrame(
        [
            {
                "symbol": "AAPL",
                "exchange": "NYSE",
                "start_date": dt.date(2026, 7, 1),
                "end_date": dt.date(2026, 7, 1),
                "delisted": False,
            }
        ]
    )
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save({"AAPL": {"status": "done"}})
    client = MagicMock()
    client.get_eod_prices.return_value = [
        {**_eod_rows()[0], "date": "1999-12-01"},
        {**_eod_rows()[0], "date": "2026-07-01"},
    ]
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5
    kwargs = {
        "engine": MagicMock(),
        "client": client,
        "checkpoint_path": checkpoint_path,
        "rate_limiter": rate_limiter,
        "start": dt.date(1999, 12, 1),
        "end": dt.date(2026, 7, 1),
        "full_history": True,
    }

    run_ingest(**kwargs)
    client.get_eod_prices.assert_called_once_with("AAPL", exchange="NYSE", from_=None, to=None)
    status_table.read.return_value = status_table.upsert.call_args.args[0]
    assert status_table.read.return_value.iloc[0]["last_trading_date"] is None
    client.get_eod_prices.reset_mock()
    client.get_eod_prices.return_value = [{**_eod_rows()[0], "date": "2026-07-02"}]
    kwargs["end"] = dt.date(2026, 7, 2)

    run_ingest(**kwargs)
    client.get_eod_prices.assert_called_once_with(
        "AAPL", exchange="NYSE", from_="2026-07-02", to="2026-07-02"
    )
    status = status_table.upsert.call_args.args[0].iloc[0]
    assert status["last_trading_date"] is None
    assert status["start_date"] == dt.date(1999, 12, 1)


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_full_history_retries_empty_response_for_delisted_ticker(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [{"symbol": "OLD", "exchange": "NYSE", "delisted": True}]
    )
    status_table = mock_status_cls.return_value
    status_table.read.return_value = pd.DataFrame()
    client = MagicMock()
    client.get_eod_prices.return_value = []
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5
    kwargs = {
        "engine": MagicMock(),
        "client": client,
        "checkpoint_path": tmp_path / "checkpoint.json",
        "rate_limiter": rate_limiter,
        "start": dt.date(1999, 12, 1),
        "end": dt.date(2026, 12, 1),
        "full_history": True,
    }

    run_ingest(**kwargs)
    status = status_table.upsert.call_args.args[0]
    assert status.iloc[0]["history_result"] == "no_data"
    assert status.iloc[0]["last_trading_date"] is None
    status_table.read.return_value = status
    client.get_eod_prices.reset_mock()
    run_ingest(**kwargs)
    client.get_eod_prices.assert_called_once_with("OLD", exchange="NYSE", from_=None, to=None)


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_full_history_retries_failed_delisting_scan(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = pd.DataFrame(
        [{"symbol": "OLD", "exchange": "NYSE", "delisted": True}]
    )
    status_table = mock_status_cls.return_value
    status_table.read.return_value = pd.DataFrame(
        [
            {
                "symbol": "OLD",
                "exchange": "NYSE",
                "start_date": dt.date(2020, 1, 1),
                "end_date": dt.date(2026, 7, 1),
                "delisted": False,
                "last_trading_date": dt.date(2026, 7, 1),
                "history_checked_from": dt.date(1999, 12, 1),
                "history_checked_to": dt.date(2026, 7, 1),
                "history_result": "complete",
            }
        ]
    )
    client = MagicMock()
    client.get_eod_prices.return_value = []
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5
    kwargs = {
        "engine": MagicMock(),
        "client": client,
        "checkpoint_path": tmp_path / "checkpoint.json",
        "rate_limiter": rate_limiter,
        "start": dt.date(1999, 12, 1),
        "end": dt.date(2026, 7, 2),
        "full_history": True,
    }

    run_ingest(**kwargs)
    status = status_table.upsert.call_args.args[0]
    assert status.iloc[0]["history_checked_from"] is None
    status_table.read.return_value = status
    client.get_eod_prices.reset_mock()
    run_ingest(**kwargs)
    client.get_eod_prices.assert_called_once_with("OLD", exchange="NYSE", from_=None, to=None)


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_full_history_replaces_empty_response_placeholder_for_active_ticker(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite://")
    prices = Table(
        "prices",
        MetaData(),
        Column("symbol", String),
        Column("exchange", String),
        Column("date", Date),
    )
    prices.create(engine)
    equities = mock_equities_cls.return_value
    equities.table = prices
    equities.upsert.side_effect = lambda df, connection: connection.execute(
        prices.insert(), df[["symbol", "exchange", "date"]].to_dict("records")
    )
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL"])
    status_table = mock_status_cls.return_value
    status_table.read.return_value = pd.DataFrame(
        [
            {
                "symbol": "AAPL",
                "exchange": "NYSE",
                "start_date": dt.date(2026, 12, 1),
                "end_date": dt.date(2026, 12, 1),
                "delisted": False,
                "last_trading_date": None,
                "history_checked_from": None,
                "history_checked_to": None,
                "history_result": "no_data",
            }
        ]
    )
    client = MagicMock()
    client.get_eod_prices.return_value = [{**_eod_rows()[0], "date": "2020-01-02"}]
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 5

    run_ingest(
        engine=engine,
        client=client,
        checkpoint_path=tmp_path / "checkpoint.json",
        rate_limiter=rate_limiter,
        start=dt.date(1999, 12, 1),
        end=dt.date(2026, 12, 1),
        full_history=True,
    )

    status = status_table.upsert.call_args.args[0].iloc[0]
    assert status["start_date"] == dt.date(2020, 1, 2)
    assert status["end_date"] == dt.date(2020, 1, 2)


def test_full_history_status_rows_pass_real_table_validation() -> None:
    table = UsEquitiesIngestStatusTable(create_engine("sqlite://"))
    frame = pd.DataFrame(
        [
            {
                "symbol": "OLD",
                "exchange": "NYSE",
                "start_date": dt.date(2026, 1, 1),
                "end_date": dt.date(2026, 1, 1),
                "delisted": True,
                "last_trading_date": None,
                "history_checked_from": None,
                "history_checked_to": None,
                "history_result": "no_data",
            }
        ]
    )
    batch = table._stamp_and_validate(frame)
    assert batch.rows[0]["last_trading_date"] is None
    assert batch.rows[0]["history_result"] == "no_data"


def test_full_history_prices_and_status_pass_real_table_validation() -> None:
    engine = create_engine("sqlite://")
    client = MagicMock()
    client.get_eod_prices.return_value = [
        {**_eod_rows()[0], "date": "1998-01-02"},
        {**_eod_rows()[0], "date": "1999-12-01"},
    ]
    outcome = _pull_history_symbol(
        client,
        "AAPL",
        "NYSE",
        None,
        dt.date(1999, 12, 1),
        dt.date(2026, 12, 1),
        False,
        True,
    )
    assert outcome.equities_df is not None
    assert outcome.status_row is not None
    prices = UsEquitiesTable(engine)._stamp_and_validate(outcome.equities_df)
    status = UsEquitiesIngestStatusTable(engine)._stamp_and_validate(
        pd.DataFrame([outcome.status_row])
    )
    assert len(prices.rows) == 1
    assert prices.rows[0]["date"].date() == dt.date(1999, 12, 1)
    assert status.rows[0]["last_trading_date"] is None


def test_full_history_does_not_store_prices_after_end_date() -> None:
    client = MagicMock()
    client.get_eod_prices.return_value = [
        {**_eod_rows()[0], "date": "1999-12-01"},
        {**_eod_rows()[0], "date": "2000-01-02"},
    ]
    outcome = _pull_history_symbol(
        client,
        "OLD",
        "NYSE",
        None,
        dt.date(1999, 12, 1),
        dt.date(1999, 12, 1),
        True,
        True,
    )

    assert outcome.equities_df is not None
    assert outcome.equities_df["date"].tolist() == [dt.date(1999, 12, 1)]
    assert outcome.status_row is not None
    assert outcome.status_row["last_trading_date"] == dt.date(2000, 1, 2)


def test_full_history_clears_previous_active_last_trading_date_on_empty_response() -> None:
    client = MagicMock()
    client.get_eod_prices.return_value = []
    status = {
        "start_date": dt.date(2020, 1, 1),
        "end_date": dt.date(2026, 7, 1),
        "last_trading_date": dt.date(2026, 7, 1),
        "history_checked_from": dt.date(1999, 12, 1),
        "history_checked_to": dt.date(2026, 7, 1),
    }

    outcome = _pull_history_symbol(
        client,
        "AAPL",
        "NYSE",
        status,
        dt.date(1999, 12, 1),
        dt.date(2026, 7, 2),
        False,
        False,
    )

    assert outcome.status_row is not None
    assert outcome.status_row["last_trading_date"] is None


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
def test_full_history_prioritizes_oldest_attempt_when_budget_is_limited(
    mock_status_cls: MagicMock,
    mock_tickers_cls: MagicMock,
    mock_equities_cls: MagicMock,
    tmp_path: Path,
) -> None:
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["A", "B"])
    mock_status_cls.return_value.read.return_value = pd.DataFrame()
    checkpoint_path = tmp_path / "checkpoint.json"
    IngestCheckpoint(checkpoint_path).save({"A": {"status": "done", "last_attempted_at": "2026"}})
    client = MagicMock()
    client.get_eod_prices.return_value = []
    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 1

    run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
        start=dt.date(1999, 12, 1),
        end=dt.date(2026, 12, 1),
        full_history=True,
    )

    assert client.get_eod_prices.call_args.args[0] == "B"


@pytest.mark.parametrize(
    ("start", "end"),
    [(None, dt.date(2026, 1, 1)), (dt.date(2026, 1, 2), dt.date(2026, 1, 1))],
)
def test_full_history_requires_ordered_date_bounds(
    start: dt.date | None, end: dt.date | None
) -> None:
    with pytest.raises(ValueError, match="requires start and end"):
        run_ingest(
            engine=MagicMock(),
            client=MagicMock(),
            checkpoint_path=Path("unused"),
            rate_limiter=MagicMock(),
            start=start,
            end=end,
            full_history=True,
        )
