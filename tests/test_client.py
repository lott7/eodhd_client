from __future__ import annotations

import socket
from unittest.mock import Mock, call, patch

import pytest
import requests

from eodhd_client.client import EodhdApiError, EodhdClient


def _mock_response(status_code: int, json_data: object = None, text: str = "") -> Mock:
    response = Mock()
    response.status_code = status_code
    response.json.return_value = json_data
    response.text = text
    return response


@patch("eodhd_client.client.requests.Session.get")
def test_get_exchange_tickers_includes_type_param(mock_get: Mock) -> None:
    mock_get.return_value = _mock_response(200, json_data=[{"Code": "AAPL"}])
    client = EodhdClient(api_token="tok")

    result = client.get_exchange_tickers("NASDAQ")

    assert result == [{"Code": "AAPL"}]
    _, kwargs = mock_get.call_args
    assert kwargs["params"]["type"] == "common_stock"
    assert "delisted" not in kwargs["params"]
    assert mock_get.call_args[0][0].endswith("exchange-symbol-list/NASDAQ")


@patch("eodhd_client.client.requests.Session.get")
def test_get_exchange_tickers_includes_delisted_flag_when_requested(mock_get: Mock) -> None:
    mock_get.return_value = _mock_response(200, json_data=[])
    client = EodhdClient(api_token="tok")

    client.get_exchange_tickers("NYSE", delisted=True)

    _, kwargs = mock_get.call_args
    assert kwargs["params"]["delisted"] == "1"


@patch("eodhd_client.client.requests.Session.get")
def test_get_exchange_tickers_omits_type_param_when_none(mock_get: Mock) -> None:
    mock_get.return_value = _mock_response(200, json_data=[])
    client = EodhdClient(api_token="tok")

    client.get_exchange_tickers("NYSE", type_=None)

    _, kwargs = mock_get.call_args
    assert "type" not in kwargs["params"]


@patch("eodhd_client.client.requests.Session.get")
def test_get_eod_prices_parses_response(mock_get: Mock) -> None:
    mock_get.return_value = _mock_response(200, json_data=[{"date": "2026-07-01", "close": 1.5}])
    client = EodhdClient(api_token="tok")

    result = client.get_eod_prices("AAPL")

    assert result == [{"date": "2026-07-01", "close": 1.5}]
    assert mock_get.call_args[0][0].endswith("eod/AAPL")


@pytest.mark.parametrize(
    ("symbol", "exchange", "expected"),
    [
        ("aam", "NYSE", "AAM.US"),
        ("aapl", "NASDAQ", "AAPL.US"),
        ("brk.b", "NYSE", "BRK.B.US"),
        ("aapl.us", "NYSE", "AAPL.US"),
        ("vod", "LSE", "VOD.LSE"),
    ],
)
@patch("eodhd_client.client.requests.Session.get")
def test_get_eod_prices_formats_exchange_symbols(
    mock_get: Mock, symbol: str, exchange: str, expected: str
) -> None:
    mock_get.return_value = _mock_response(200, json_data=[])
    client = EodhdClient(api_token="tok")

    client.get_eod_prices(symbol, exchange=exchange)

    assert mock_get.call_args[0][0].endswith(f"eod/{expected}")


@patch("eodhd_client.client.requests.Session.get")
def test_get_eod_prices_rejects_empty_exchange(mock_get: Mock) -> None:
    client = EodhdClient(api_token="tok")

    with pytest.raises(ValueError, match="exchange"):
        client.get_eod_prices("AAPL", exchange=" ")

    mock_get.assert_not_called()


@patch("eodhd_client.client.requests.Session.get")
def test_401_raises_clear_error(mock_get: Mock) -> None:
    mock_get.return_value = _mock_response(401, text="Unauthorized")
    client = EodhdClient(api_token="bad-token")

    with pytest.raises(EodhdApiError, match="401"):
        client.get_eod_prices("AAPL")


@patch("eodhd_client.client.requests.Session.get")
def test_non_200_raises_clear_error(mock_get: Mock) -> None:
    mock_get.return_value = _mock_response(500, text="server error")
    client = EodhdClient(api_token="tok")

    with pytest.raises(EodhdApiError, match="500"):
        client.get_eod_prices("AAPL")


@patch("time.sleep")
@patch("eodhd_client.client.requests.Session.get")
def test_connection_error_retries_with_backoff(
    mock_get: Mock, mock_sleep: Mock
) -> None:
    mock_get.side_effect = [
        requests.ConnectionError("DNS unavailable"),
        requests.ConnectionError("DNS unavailable"),
        _mock_response(200, json_data=[]),
    ]

    assert EodhdClient(api_token="tok").get_eod_prices("AAPL") == []
    assert mock_get.call_count == 3
    assert mock_sleep.call_args_list == [call(5), call(10)]


@patch("time.sleep")
@patch("eodhd_client.client.requests.Session.get")
def test_persistent_connection_error_stops_after_retries(
    mock_get: Mock, mock_sleep: Mock
) -> None:
    mock_get.side_effect = requests.ConnectionError("DNS unavailable")

    with pytest.raises(requests.ConnectionError, match="DNS unavailable"):
        EodhdClient(api_token="tok").get_eod_prices("AAPL")

    assert mock_get.call_count == 4
    assert mock_sleep.call_args_list == [call(5), call(10), call(20)]


@patch("time.sleep")
@patch("socket.getaddrinfo", side_effect=socket.gaierror("DNS unavailable"))
def test_dns_failure_retries_through_real_http_adapter(
    mock_resolve: Mock, mock_sleep: Mock
) -> None:
    client = EodhdClient(api_token="tok")
    client._session.trust_env = False

    with pytest.raises(requests.ConnectionError):
        client.get_eod_prices("AAPL")

    assert mock_resolve.call_count == 4
    assert mock_sleep.call_args_list == [call(5), call(10), call(20)]
