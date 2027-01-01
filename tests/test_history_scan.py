from __future__ import annotations

import datetime as dt
import logging
from typing import Any
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from eodhd_client.client import EodhdClient
from eodhd_client.ingest import _pull_history_symbol, _resolve_ingest_targets, run_ingest


@patch("eodhd_client.ingest.UsTickersTable")
def test_target_filter_matches_symbol_and_exchange(mock_tickers: MagicMock) -> None:
    mock_tickers.return_value.read.return_value = pd.DataFrame(
        [
            {"symbol": "AAB", "exchange": "NYSE", "delisted": True},
            {"symbol": "AAB", "exchange": "NASDAQ", "delisted": False},
            {"symbol": "ABC", "exchange": "NYSE", "delisted": False},
        ]
    )
    engine = MagicMock()

    assert _resolve_ingest_targets(engine, symbols=[("AAB", "NYSE")]) == [("AAB", "NYSE", True)]
    assert _resolve_ingest_targets(engine, symbols=[("AAB", "NASDAQ"), ("ABC", "NYSE")]) == [
        ("AAB", "NASDAQ", False),
        ("ABC", "NYSE", False),
    ]
    assert _resolve_ingest_targets(engine, symbols=[]) == []
    assert len(_resolve_ingest_targets(engine)) == 3


@patch("eodhd_client.ingest.UsEquitiesIngestStatusTable")
@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
def test_run_ingest_pulls_only_the_selected_pair(
    mock_tickers: MagicMock, mock_equities: MagicMock, mock_status: MagicMock
) -> None:
    mock_tickers.return_value.read.return_value = pd.DataFrame(
        [
            {"symbol": "AAB", "exchange": "NYSE", "delisted": True},
            {"symbol": "AAB", "exchange": "NASDAQ", "delisted": False},
        ]
    )
    mock_status.return_value.read.return_value = pd.DataFrame()
    engine = MagicMock()
    engine.begin.return_value.__enter__.return_value.execute.return_value.one.return_value = (
        None,
        None,
    )
    client = MagicMock()
    client.get_eod_prices.return_value = []
    limiter = MagicMock()
    limiter.remaining_calls.return_value = 10

    result = run_ingest(engine, client, limiter, symbols=[("AAB", "NYSE")])

    assert result == {"attempted": 1, "succeeded": 1, "failed": 0}
    client.get_eod_prices.assert_called_once_with("AAB", exchange="NYSE", from_=None, to=None)
    assert mock_status.return_value.upsert.call_args.args[0].iloc[0]["exchange"] == "NYSE"
    mock_equities.return_value.upsert.assert_not_called()


@patch("eodhd_client.ingest.UsTickersTable")
def test_target_filter_rejects_symbol_without_exchange(mock_tickers: MagicMock) -> None:
    invalid_symbols: Any = ["AAB"]
    with pytest.raises(ValueError, match=r"symbol.*exchange"):
        _resolve_ingest_targets(MagicMock(), symbols=invalid_symbols)
    mock_tickers.assert_not_called()


@pytest.mark.parametrize(
    ("last_date", "before_cutoff"),
    [("1999-11-30", True), ("1999-12-01", False)],
)
@patch("eodhd_client.client.requests.Session.get")
def test_history_scan_requests_unbounded_start_and_logs_cutoff(
    mock_get: MagicMock, caplog: pytest.LogCaptureFixture, last_date: str, before_cutoff: bool
) -> None:
    mock_get.return_value.status_code = 200
    mock_get.return_value.json.return_value = [
        {
            "date": last_date,
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "adjusted_close": 1.5,
            "volume": 100,
        }
    ]
    caplog.set_level(logging.INFO, logger="eodhd_client")

    outcome = _pull_history_symbol(
        EodhdClient(api_token="test-token"),
        "OLD",
        "NYSE",
        None,
        dt.date(1999, 12, 1),
        dt.date(2026, 12, 1),
        True,
        True,
    )

    params = mock_get.call_args.kwargs["params"]
    assert "from" not in params
    assert params["to"] == "2026-12-01"
    assert outcome.status_row is not None
    assert outcome.status_row["last_trading_date"] == dt.date.fromisoformat(last_date)
    expected_result = "before_cutoff" if before_cutoff else "complete"
    assert outcome.status_row["history_result"] == expected_result
    assert (outcome.equities_df is None) is before_cutoff
    assert (f"OLD (NYSE): last trading date {last_date}" in caplog.text) is before_cutoff


@patch("eodhd_client.client.requests.Session.get")
def test_incremental_request_keeps_start_date(mock_get: MagicMock) -> None:
    mock_get.return_value.status_code = 200
    mock_get.return_value.json.return_value = []
    status = {
        "start_date": dt.date(1999, 12, 1),
        "end_date": dt.date(2026, 7, 1),
        "last_trading_date": None,
        "history_checked_from": dt.date(1999, 12, 1),
        "history_checked_to": dt.date(2026, 7, 1),
    }

    _pull_history_symbol(
        EodhdClient(api_token="test-token"),
        "AAPL",
        "NYSE",
        status,
        dt.date(1999, 12, 1),
        dt.date(2026, 7, 2),
        False,
        False,
    )

    assert mock_get.call_args.kwargs["params"]["from"] == "2026-07-02"
