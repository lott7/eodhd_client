"""Ingest EOD price history and track per-symbol progress."""

from __future__ import annotations

import datetime as dt
import logging
from dataclasses import dataclass
from typing import Any

import pandas as pd
from sqlalchemy import func, select
from sqlalchemy.engine import Engine
from util.db import UsEquitiesIngestStatusTable, UsEquitiesTable, UsTickersTable

from .client import EodhdApiError, EodhdClient
from .rate_limiter import RateLimiter

logger = logging.getLogger("eodhd_client")


@dataclass(frozen=True)
class PullOutcome:
    """Describe the result of a single-symbol price pull.

    Attributes:
        attempted: Whether an API call was made.
        succeeded: Whether the API call returned without an error.
        equities_df: Price rows ready to upsert. None if the API returned no rows or the pull
            failed.
        status_row: Ingest status record to upsert. None if there is nothing to record.
        error: Error message from a failed pull. None on success.
    """

    attempted: bool
    succeeded: bool
    equities_df: pd.DataFrame | None
    status_row: dict[str, Any] | None
    error: str | None = None


def _resolve_ingest_targets(
    engine: Engine,
    schema: str | None = None,
    symbols: list[tuple[str, str]] | None = None,
) -> list[tuple[str, str, bool]]:
    """Return every tracked (symbol, exchange, delisted) row.

    Delisted symbols still have real historical EOD data worth ingesting
    once; excluding them here would drop that history from us_equities
    entirely for any symbol delisted before its first successful pull.

    Args:
        engine: Database engine holding the tickers table.
        schema: Database schema of the tickers table. None uses the default schema.
        symbols: Restrict the result to these (symbol, exchange) pairs. None keeps all tickers.

    Returns:
        One (symbol, exchange, delisted) tuple per tracked ticker.
    """
    if symbols is not None and any(
        not isinstance(pair, tuple)
        or len(pair) != 2
        or not all(isinstance(value, str) and value for value in pair)
        for pair in symbols
    ):
        raise ValueError("symbols must contain (symbol, exchange) string pairs")

    table = UsTickersTable(engine, schema=schema)
    tickers_df = table.read()
    if tickers_df.empty:
        return []
    targets = list(
        zip(tickers_df["symbol"], tickers_df["exchange"], tickers_df["delisted"], strict=True)
    )
    if symbols is None:
        return targets
    selected = set(symbols)
    return [target for target in targets if (target[0], target[1]) in selected]


def _is_delisted(value: object) -> bool:
    return value is True


def _needs_history_scan(
    status: dict[str, Any] | None, start: dt.date, end: dt.date, delisted: bool
) -> bool:
    if (
        status is None
        or status["history_checked_from"] is None
        or status["history_checked_to"] is None
    ):
        return True
    if start < status["history_checked_from"]:
        return True
    if delisted and not _is_delisted(status["delisted"]):
        return True
    last_date = status["last_trading_date"]
    checked_to = status["history_checked_to"]
    return bool(
        delisted
        and last_date is not None
        and checked_to is not None
        and last_date > checked_to
        and end > checked_to
    )


def _optional_status_value(value: Any) -> Any:
    return None if pd.isna(value) else value


def _pull_history_symbol(
    client: EodhdClient,
    symbol: str,
    exchange: str,
    status: dict[str, Any] | None,
    start: dt.date,
    end: dt.date,
    delisted: bool,
    scan_history: bool,
) -> PullOutcome:
    request_start = start
    if not scan_history and status is not None and status["end_date"] is not None:
        request_start = max(start, status["end_date"] + dt.timedelta(days=1))
    try:
        rows = client.get_eod_prices(
            symbol,
            exchange=exchange,
            from_=None if scan_history else request_start.isoformat(),
            to=end.isoformat(),
        )
    except EodhdApiError as exc:
        return PullOutcome(True, False, None, None, str(exc))

    previous = status or {}
    dates = [dt.date.fromisoformat(row["date"]) for row in rows]
    latest = max(dates, default=None)
    previous_latest = previous.get("last_trading_date")
    if previous_latest is not None and (latest is None or previous_latest > latest):
        latest = previous_latest
    selected = [row for row, date in zip(rows, dates, strict=True) if start <= date <= end]
    prices = _eod_rows_to_df(symbol, exchange, selected) if selected else None
    if not rows:
        logger.warning("EODHD returned no price rows for %s (%s); will retry", symbol, exchange)

    old_start = previous.get("start_date")
    old_end = previous.get("end_date")
    if prices is not None:
        price_start = min(prices["date"])
        price_end = max(prices["date"])
        range_start = min(old_start, price_start) if old_start is not None else price_start
        range_end = max(old_end, price_end) if old_end is not None else price_end
    elif old_start is not None and old_end is not None:
        range_start, range_end = old_start, old_end
    else:
        range_start = range_end = None

    before_cutoff = bool(delisted and rows and latest is not None and latest < start)
    if before_cutoff:
        logger.info("%s (%s): last trading date %s", symbol, exchange, latest)
    result = "before_cutoff" if before_cutoff else "complete" if selected else "no_data"
    checked_from = previous.get("history_checked_from")
    if scan_history:
        checked_from = start
    checked_to = end

    return PullOutcome(
        attempted=True,
        succeeded=True,
        equities_df=prices,
        status_row={
            "symbol": symbol,
            "exchange": exchange,
            "start_date": range_start,
            "end_date": range_end,
            "delisted": delisted,
            "last_trading_date": latest if delisted else None,
            "history_checked_from": checked_from,
            "history_checked_to": checked_to,
            "history_result": result,
        },
    )


def _pull_symbol(
    client: EodhdClient,
    symbol: str,
    exchange: str,
    existing_status: dict[str, Any] | None,
    start: dt.date | None,
    end: dt.date | None,
    ticker_delisted: bool,
) -> PullOutcome:
    try:
        rows = client.get_eod_prices(
            symbol,
            exchange=exchange,
            from_=start.isoformat() if start is not None else None,
            to=end.isoformat() if end is not None else None,
        )
    except EodhdApiError as exc:
        return PullOutcome(
            attempted=True, succeeded=False, equities_df=None, status_row=None, error=str(exc)
        )

    if not rows:
        logger.warning(
            "EODHD returned no price rows for %s (%s), requested %s to %s",
            symbol,
            exchange,
            start,
            end,
        )

    equities_df = _eod_rows_to_df(symbol, exchange, rows) if rows else None
    status_row: dict[str, Any] | None = None
    if rows:
        pulled_df = pd.DataFrame(rows)
        pulled_dates = pd.to_datetime(pulled_df["date"]).dt.date
        pulled_start = pulled_dates.min()
        pulled_end = pulled_dates.max()
        old_start = existing_status.get("start_date") if existing_status else None
        old_end = existing_status.get("end_date") if existing_status else None
        widened_start = min(old_start, pulled_start) if old_start is not None else pulled_start
        widened_end = max(old_end, pulled_end) if old_end is not None else pulled_end
        status_row = {
            "symbol": symbol,
            "exchange": exchange,
            "start_date": widened_start,
            "end_date": widened_end,
            "delisted": ticker_delisted,
        }
        if not ticker_delisted:
            status_row["last_trading_date"] = None
    else:
        status_row = {
            "symbol": symbol,
            "exchange": exchange,
            "start_date": existing_status.get("start_date") if existing_status else None,
            "end_date": existing_status.get("end_date") if existing_status else None,
            "delisted": ticker_delisted,
            "history_checked_from": start,
            "history_checked_to": end,
            "history_result": "no_data",
        }

    return PullOutcome(
        attempted=True,
        succeeded=True,
        equities_df=equities_df,
        status_row=status_row,
    )


def pull_symbol(
    client: EodhdClient,
    symbol: str,
    exchange: str,
    existing_status: dict[str, Any] | None = None,
    start: dt.date | None = None,
    end: dt.date | None = None,
    ticker_delisted: bool = False,
) -> PullOutcome:
    """Pull one symbol without running a full ingest pass.

    An API error is reported in the returned outcome, not raised.

    Args:
        client: API client used for the request.
        symbol: Ticker symbol to pull.
        exchange: Exchange code of the symbol.
        existing_status: Recorded coverage for the symbol. The new status row widens this
            date range. None if the symbol has no status yet.
        start: First date to request. None leaves the start unbounded.
        end: Last date to request. None leaves the end unbounded.
        ticker_delisted: Whether the ticker is marked delisted. A delisted ticker always gets
            a status row, even when the API returns no rows.

    Returns:
        The pull result, including price rows and the status row to record.
    """
    return _pull_symbol(
        client=client,
        symbol=symbol,
        exchange=exchange,
        existing_status=existing_status,
        start=start,
        end=end,
        ticker_delisted=ticker_delisted,
    )


def _eod_rows_to_df(symbol: str, exchange: str, rows: list[dict[str, Any]]) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    df["symbol"] = symbol
    df["exchange"] = exchange
    df["date"] = pd.to_datetime(df["date"]).dt.date
    return df[
        [
            "symbol",
            "exchange",
            "date",
            "open",
            "high",
            "low",
            "close",
            "adjusted_close",
            "volume",
        ]
    ]


def _needs_refetch(
    existing_status: dict[str, Any] | None,
    start: dt.date | None,
    end: dt.date | None,
) -> bool:
    """Determine whether a symbol needs another pull for the requested range.

    Re-pulls are driven only by the requested upper bound. Once a symbol
    has been ingested through a given `end_date`, asking again with an
    earlier `start` does not requeue it just to backfill older history.
    A symbol with no requested range never needs refetching just because
    it's DONE; one is only owed a refetch when a caller asks for dates
    later than what us_equities_ingest_status already records as covered.

    Args:
        existing_status: Recorded coverage for the symbol. None if the symbol has no status.
        start: Requested first date. None if not requested.
        end: Requested last date. None if not requested.

    Returns:
        True if the requested range reaches past the recorded coverage.
    """
    if existing_status is None or existing_status["end_date"] is None:
        return True
    if end is not None and existing_status["end_date"] < end:
        return True
    return start is not None and end is None and bool(existing_status["end_date"] < start)


def run_ingest(
    engine: Engine,
    client: EodhdClient,
    rate_limiter: RateLimiter,
    schema: str | None = None,
    symbols: list[tuple[str, str]] | None = None,
    start: dt.date | None = None,
    end: dt.date | None = None,
    force: bool = False,
    full_history: bool = False,
) -> dict[str, int]:
    """Run one ingest pass for unattempted or under-covered symbols.

    Record attempts and coverage in the status table. Retry empty results on a later
    UTC day, after unattempted symbols. Retry API errors only when forced.

    Args:
        engine: Database engine for the tickers, equities and ingest status tables.
        client: API client used for price requests.
        rate_limiter: Daily call budget. Its remaining calls cap the symbols pulled.
        schema: Database schema of the tables. None uses the default schema.
        symbols: Restrict the pass to these (symbol, exchange) pairs. None covers all tickers.
        start: First date to store. Non-history mode also uses it as the request start.
        end: Last date to request. None leaves the end unbounded.
        force: Pull all selected symbols, including completed and recorded delisted symbols.
        full_history: Scan available history through `end` once, then update active symbols
            incrementally. Store prices from `start` onward. Requires inclusive date bounds.

    Returns:
        Counts of symbols "attempted", "succeeded" and "failed" in this pass.

    Raises:
        ValueError: If symbols are not pairs or full-history mode lacks valid date bounds.
    """
    if full_history and (start is None or end is None or start > end):
        raise ValueError("full_history requires start and end dates with start <= end")

    ingest_targets = _resolve_ingest_targets(engine, schema=schema, symbols=symbols)
    equities_table = UsEquitiesTable(engine, schema=schema, create_if_missing=True)
    ingest_status_table = UsEquitiesIngestStatusTable(engine, schema=schema, create_if_missing=True)

    status_df = ingest_status_table.read()
    status_by_key = {
        (row.symbol, row.exchange): {
            "symbol": row.symbol,
            "exchange": row.exchange,
            "start_date": _optional_status_value(row.start_date),
            "end_date": _optional_status_value(row.end_date),
            "delisted": getattr(row, "delisted", None),
            "last_trading_date": _optional_status_value(getattr(row, "last_trading_date", None)),
            "history_checked_from": _optional_status_value(
                getattr(row, "history_checked_from", None)
            ),
            "history_checked_to": _optional_status_value(getattr(row, "history_checked_to", None)),
            "history_result": _optional_status_value(getattr(row, "history_result", None)),
            "last_attempted_at": _optional_status_value(getattr(row, "last_attempted_at", None)),
            "last_error": _optional_status_value(getattr(row, "last_error", None)),
        }
        for row in status_df.itertuples(index=False)
    }
    today = dt.datetime.now(dt.UTC).date()
    pending: list[tuple[str, str, bool]] = []
    for symbol, exchange, ticker_delisted in ingest_targets:
        delisted = _is_delisted(ticker_delisted)
        status = status_by_key.get((symbol, exchange))
        if force or status is None:
            pending.append((symbol, exchange, delisted))
            continue
        if status["last_error"] is not None:
            continue
        if status["history_result"] == "no_data":
            attempted = status["last_attempted_at"]
            if attempted is None or attempted.date() < today:
                pending.append((symbol, exchange, delisted))
            continue
        if full_history:
            assert start is not None and end is not None
            if _needs_history_scan(status, start, end, delisted) or (
                not delisted
                and (status["history_checked_to"] is None or status["history_checked_to"] < end)
            ):
                pending.append((symbol, exchange, delisted))
        elif not _is_delisted(status["delisted"]) and (
            delisted or _needs_refetch(status, start, end)
        ):
            pending.append((symbol, exchange, delisted))
    if not force:
        pending.sort(
            key=lambda item: (
                status_by_key.get((item[0], item[1])) is not None,
                (status_by_key.get((item[0], item[1])) or {}).get("last_attempted_at")
                or dt.datetime.min,
            )
        )

    summary = {"attempted": 0, "succeeded": 0, "failed": 0}
    budget = rate_limiter.remaining_calls()
    logger.info("Ingest selected %d symbols; %d calls remaining", len(pending), budget)
    if len(pending) > budget:
        logger.warning(
            "Daily call budget: only %d of %d symbols can be attempted",
            budget,
            len(pending),
        )

    for symbol, exchange, delisted in pending[:budget]:
        existing_status = status_by_key.get((symbol, exchange))
        summary["attempted"] += 1
        now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
        if full_history:
            assert start is not None and end is not None
            outcome = _pull_history_symbol(
                client,
                symbol,
                exchange,
                existing_status,
                start,
                end,
                delisted,
                force
                or _needs_history_scan(existing_status, start, end, delisted)
                or (
                    existing_status is not None
                    and existing_status["history_result"] == "no_data"
                    and existing_status["end_date"] is None
                ),
            )
        else:
            outcome = _pull_symbol(
                client,
                symbol,
                exchange,
                status_by_key.get((symbol, exchange)),
                start,
                end,
                delisted
                or (existing_status is not None and _is_delisted(existing_status.get("delisted"))),
            )
        if outcome.attempted:
            rate_limiter.record_calls(1)
        status_row = (
            outcome.status_row
            or existing_status
            or {
                "symbol": symbol,
                "exchange": exchange,
                "start_date": None,
                "end_date": None,
                "delisted": delisted,
            }
        )
        status_row["last_attempted_at"] = now
        status_row["last_error"] = outcome.error
        if outcome.succeeded and not full_history and outcome.equities_df is not None:
            status_row["history_result"] = "complete"
        with engine.begin() as conn:
            if outcome.equities_df is not None:
                equities_table.upsert(outcome.equities_df, connection=conn)
            if existing_status is None:
                prices = equities_table.table
                first, last = conn.execute(
                    select(func.min(prices.c.date), func.max(prices.c.date)).where(
                        prices.c.symbol == symbol, prices.c.exchange == exchange
                    )
                ).one()
                status_row["start_date"] = first
                status_row["end_date"] = last
            ingest_status_table.upsert(pd.DataFrame([status_row]), connection=conn)
        status_by_key[(symbol, exchange)] = status_row
        result = "succeeded" if outcome.succeeded else "failed"
        summary[result] += 1
        logger.info("%s: %s", symbol, result)

    return summary
