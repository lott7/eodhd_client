from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

from eodhd_client.tickers import sync_tickers


def _make_client(nyse_rows: list[dict[str, Any]], nasdaq_rows: list[dict[str, Any]]) -> MagicMock:
    client = MagicMock()

    def _get_exchange_tickers(
        exchange_code: str, type_: str = "common_stock"
    ) -> list[dict[str, Any]]:
        return nyse_rows if exchange_code == "NYSE" else nasdaq_rows

    client.get_exchange_tickers.side_effect = _get_exchange_tickers
    return client


@patch("eodhd_client.tickers.UsTickersTable")
def test_sync_tickers_upserts_combined_nyse_and_nasdaq(mock_table_cls: MagicMock) -> None:
    mock_table = MagicMock()
    mock_table.read.return_value = []
    mock_table_cls.return_value = mock_table

    client = _make_client(
        nyse_rows=[
            {
                "Code": "IBM",
                "Name": "IBM Corp",
                "Country": "USA",
                "Currency": "USD",
                "Type": "Common Stock",
                "Isin": "US1",
            }
        ],
        nasdaq_rows=[
            {
                "Code": "AAPL",
                "Name": "Apple",
                "Country": "USA",
                "Currency": "USD",
                "Type": "Common Stock",
                "Isin": "US2",
            }
        ],
    )

    df = sync_tickers(engine=MagicMock(), client=client)

    assert set(df["symbol"]) == {"IBM", "AAPL"}
    assert set(df["exchange"]) == {"NYSE", "NASDAQ"}
    assert (~df["selected"]).all()
    mock_table.upsert.assert_called_once()


@patch("eodhd_client.tickers.UsTickersTable")
def test_sync_tickers_preserves_existing_selected_flags(mock_table_cls: MagicMock) -> None:
    mock_table = MagicMock()
    mock_table.read.return_value = [{"symbol": "IBM", "exchange": "NYSE", "selected": True}]
    mock_table_cls.return_value = mock_table

    client = _make_client(
        nyse_rows=[
            {
                "Code": "IBM",
                "Name": "IBM Corp",
                "Country": "USA",
                "Currency": "USD",
                "Type": "Common Stock",
                "Isin": "US1",
            }
        ],
        nasdaq_rows=[
            {
                "Code": "AAPL",
                "Name": "Apple",
                "Country": "USA",
                "Currency": "USD",
                "Type": "Common Stock",
                "Isin": "US2",
            }
        ],
    )

    df = sync_tickers(engine=MagicMock(), client=client)

    ibm_row = df[df["symbol"] == "IBM"].iloc[0]
    aapl_row = df[df["symbol"] == "AAPL"].iloc[0]
    assert bool(ibm_row["selected"]) is True
    assert bool(aapl_row["selected"]) is False
