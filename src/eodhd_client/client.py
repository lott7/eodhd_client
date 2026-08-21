from __future__ import annotations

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
    backoff_factor=0.5,
    status_forcelist=(429, 500, 502, 503, 504),
    allowed_methods=("GET",),
)


class EodhdApiError(RuntimeError):
    """Raised for non-2xx responses from the EODHD API."""


class EodhdClient:
    """Thin wrapper around the EODHD REST API."""

    def __init__(self, api_token: str, base_url: str = BASE_URL, timeout: float = 30.0) -> None:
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
        """Get all currently active tickers listed on an exchange.

        `exchange_code` is a single exchange, e.g. 'NYSE' or 'NASDAQ' (not
        the unified 'US' code). `type_` filters by asset type (e.g.
        'common_stock'); pass None to omit the filter entirely.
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
    ) -> list[dict[str, Any]]:
        """Get end-of-day OHLCV history for a single symbol (1 API call)."""
        params: dict[str, Any] = {"period": period}
        if from_ is not None:
            params["from"] = from_
        if to is not None:
            params["to"] = to
        if order is not None:
            params["order"] = order
        return list(self._get(f"eod/{symbol}", params=params))
