from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

from eodhd_client.client import EodhdApiError
from eodhd_client.ingest import IngestCheckpoint, reset_ingest_state, run_ingest


def _selected_rows(symbols: list[str]) -> list[dict[str, object]]:
    return [{"symbol": symbol, "selected": True} for symbol in symbols]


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


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
def test_run_ingest_processes_pending_symbols_within_budget(
    mock_tickers_cls: MagicMock, mock_equities_cls: MagicMock, tmp_path: Path
) -> None:
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL", "IBM", "MSFT"])
    mock_equities_cls.return_value = MagicMock()

    client = MagicMock()
    client.get_eod_prices.return_value = _eod_rows()

    rate_limiter = MagicMock()
    rate_limiter.remaining_calls.return_value = 2

    checkpoint_path = tmp_path / "checkpoint.json"
    summary = run_ingest(
        engine=MagicMock(),
        client=client,
        checkpoint_path=checkpoint_path,
        rate_limiter=rate_limiter,
    )

    assert summary == {"attempted": 2, "succeeded": 2, "failed": 0}
    assert mock_equities_cls.return_value.upsert.call_count == 2


@patch("eodhd_client.ingest.UsEquitiesTable")
@patch("eodhd_client.ingest.UsTickersTable")
def test_run_ingest_marks_errors_and_continues(
    mock_tickers_cls: MagicMock, mock_equities_cls: MagicMock, tmp_path: Path
) -> None:
    mock_tickers_cls.return_value.read.return_value = _selected_rows(["AAPL"])
    mock_equities_cls.return_value = MagicMock()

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
def test_checkpoint_drops_deselected_symbols(
    mock_tickers_cls: MagicMock, mock_equities_cls: MagicMock, tmp_path: Path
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
