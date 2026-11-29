from __future__ import annotations

import datetime as dt
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from eodhd_client.client import EodhdApiError, EodhdClient
from eodhd_client.ingest import IngestCheckpoint, pull_symbol, reset_ingest_state, run_ingest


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
    state = IngestCheckpoint(checkpoint_path).load()
    assert state["AAPL"]["status"] == "error"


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
        symbols=["AAPL"],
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
        symbols=["AAM"],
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
