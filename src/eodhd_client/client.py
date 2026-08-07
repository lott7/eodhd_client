from __future__ import annotations

from typing import Any

import requests

BASE_URL = "https://eodhd.com/api"


class EodhdApiError(RuntimeError):
    """Raised for non-2xx responses from the EODHD API."""


class EodhdClient:
    """Thin wrapper around the EODHD REST API."""

    def __init__(self, api_token: str, base_url: str = BASE_URL, timeout: float = 30.0) -> None:
        self.api_token = api_token
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        query: dict[str, Any] = {"api_token": self.api_token, "fmt": "json"}
        if params:
            query.update(params)
        url = f"{self.base_url}/{path.lstrip('/')}"
        response = requests.get(url, params=query, timeout=self.timeout)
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
        self, exchange_code: str, type_: str | None = "common_stock"
    ) -> list[dict[str, Any]]:
        """Get all currently active tickers listed on an exchange.

        `exchange_code` is a single exchange, e.g. 'NYSE' or 'NASDAQ' (not
        the unified 'US' code). `type_` filters by asset type (e.g.
        'common_stock'); pass None to omit the filter entirely.
        """
        params: dict[str, Any] = {}
        if type_ is not None:
            params["type"] = type_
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
