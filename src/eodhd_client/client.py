"""Request ticker and end-of-day price data from EODHD."""

from __future__ import annotations

import logging
import time
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://eodhd.com/api"
# Retries transient failures (429/5xx) with backoff; a run_ingest pass makes
# many sequential per-symbol calls, so a pooled/keep-alive session avoids a
# fresh TCP+TLS handshake on every request.
_RETRY = Retry(
    total=3,
    connect=0,
    backoff_factor=0.5,
    status_forcelist=(429, 500, 502, 503, 504),
    allowed_methods=("GET",),
)

logger = logging.getLogger("eodhd_client")


class EodhdApiError(RuntimeError):
    """Signal a response from the EODHD API with a status other than 200."""


class EodhdClient:
    """Provide a thin wrapper around the EODHD REST API."""

    def __init__(self, api_token: str, base_url: str = BASE_URL, timeout: float = 30.0) -> None:
        """Initialize the API endpoint, credentials and HTTP session.

        Args:
            api_token: EODHD API token sent with every request.
            base_url: API root URL. A trailing slash is removed.
            timeout: Per-request timeout in seconds.
        """
        self.api_token = api_token
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._session = requests.Session()
        adapter = HTTPAdapter(max_retries=_RETRY)
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)

    def _get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        query: dict[str, Any] = {"api_token": self.api_token, "fmt": "json"}
        if params:
            query.update(params)
        url = f"{self.base_url}/{path.lstrip('/')}"
        for delay in (5, 10, 20):
            try:
                response = self._session.get(url, params=query, timeout=self.timeout)
                break
            except requests.ConnectionError:
                logger.warning("EODHD connection failed; retrying in %d seconds", delay)
                time.sleep(delay)
        else:
            response = self._session.get(url, params=query, timeout=self.timeout)
        if response.status_code == 401:
            raise EodhdApiError(
                f"EODHD API returned 401 Unauthorized for {url} — check the api_token."
            )
        if response.status_code != 200:
            raise EodhdApiError(
                f"EODHD API request to {url} failed with status {response.status_code}: "
                f"{response.text[:500]}"
            )
        return response.json()

    def get_exchange_tickers(
        self,
        exchange_code: str,
        type_: str | None = "common_stock",
        delisted: bool = False,
    ) -> list[dict[str, Any]]:
        """Get tickers listed on an exchange.

        Args:
            exchange_code: Single exchange such as "NYSE" or "NASDAQ", not the unified "US"
                code.
            type_: Asset type filter such as "common_stock". None omits the filter.
            delisted: Request inactive tickers instead of active ones.

        Returns:
            One ticker record per listing, as returned by the API.

        Raises:
            EodhdApiError: If the API returns a status other than 200.
        """
        params: dict[str, Any] = {}
        if type_ is not None:
            params["type"] = type_
        if delisted:
            params["delisted"] = "1"
        return list(self._get(f"exchange-symbol-list/{exchange_code}", params=params))

    def get_eod_prices(
        self,
        symbol: str,
        period: str = "d",
        from_: str | None = None,
        to: str | None = None,
        order: str | None = None,
        *,
        exchange: str | None = None,
    ) -> list[dict[str, Any]]:
        """Get end-of-day OHLCV history for a single symbol (1 API call).

        NYSE and NASDAQ symbols use EODHD's unified US exchange suffix. Other
        exchanges use their supplied code. If `exchange` is omitted, the
        symbol is passed through unchanged.

        Args:
            symbol: Ticker symbol, with or without the exchange suffix.
            period: Bar size: "d" daily, "w" weekly or "m" monthly.
            from_: Start date as YYYY-MM-DD. None leaves the start unbounded.
            to: End date as YYYY-MM-DD. None leaves the end unbounded.
            order: Sort order, "a" ascending or "d" descending. None uses the API default.
            exchange: Exchange code used to build the EODHD symbol suffix. None passes
                `symbol` unchanged.

        Returns:
            One OHLCV record per bar, as returned by the API.

        Raises:
            ValueError: If `exchange` is empty or whitespace.
            EodhdApiError: If the API returns a status other than 200.
        """
        if exchange is not None:
            exchange_code = exchange.strip().upper()
            if not exchange_code:
                raise ValueError("exchange must not be empty")
            if exchange_code in ("NYSE", "NASDAQ"):
                exchange_code = "US"
            symbol = symbol.upper()
            if not symbol.endswith(f".{exchange_code}"):
                symbol = f"{symbol}.{exchange_code}"
        params: dict[str, Any] = {"period": period}
        if from_ is not None:
            params["from"] = from_
        if to is not None:
            params["to"] = to
        if order is not None:
            params["order"] = order
        return list(self._get(f"eod/{symbol}", params=params))
