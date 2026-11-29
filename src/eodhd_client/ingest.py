"""Ingest EOD price history and track per-symbol progress."""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy.engine import Engine
from util.db import UsEquitiesIngestStatusTable, UsEquitiesTable, UsTickersTable

from .client import EodhdApiError, EodhdClient
from .rate_limiter import RateLimiter

PENDING = "pending"
DONE = "done"
ERROR = "error"


@dataclass(frozen=True)
class PullOutcome:
    """Describe the result of a single-symbol price pull."""

    attempted: bool
    succeeded: bool
    equities_df: pd.DataFrame | None
    status_row: dict[str, Any] | None
    error: str | None = None


class IngestCheckpoint:
    """Store per-symbol ingest status in a local checkpoint.

    The gitignored JSON file holds operational progress, not SQL research data.
    """

    def __init__(self, state_path: Path) -> None:
        """Initialize the checkpoint file path."""
        self.state_path = state_path

    def load(self) -> dict[str, dict[str, Any]]:
        """Load checkpoint entries, returning an empty mapping for a new file."""
        if not self.state_path.exists():
            return {}
        return dict(json.loads(self.state_path.read_text(encoding="utf-8")))

    def save(self, state: dict[str, dict[str, Any]]) -> None:
        """Save checkpoint entries to the local JSON file."""
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.state_path.write_text(json.dumps(state, default=str), encoding="utf-8")

    def sync_with_selected_symbols(self, selected_symbols: list[str]) -> dict[str, dict[str, Any]]:
        """Re-seed the checkpoint from the current tracked-symbol set.

        Newly-tracked symbols are added as pending; symbols no longer
        tracked are dropped entirely (they stop being ingested).
        """
        state = self.load()
        new_state = {
            symbol: state.get(symbol, {"status": PENDING, "last_attempted_at": None})
            for symbol in selected_symbols
        }
        self.save(new_state)
        return new_state

    def reset(self) -> dict[str, dict[str, Any]]:
        """Re-queue every known symbol as pending (e.g. for a paid-plan backfill)."""
        state = self.load()
        for record in state.values():
            record["status"] = PENDING
        self.save(state)
        return state


def _resolve_ingest_targets(
    engine: Engine,
    schema: str | None = None,
    symbols: list[str] | None = None,
) -> list[tuple[str, str, bool]]:
    """Return every tracked (symbol, exchange, delisted) row.

    Delisted symbols still have real historical EOD data worth ingesting
    once; excluding them here would drop that history from us_equities
    entirely for any symbol delisted before its first successful pull.
    """
    table = UsTickersTable(engine, schema=schema)
    tickers_df = table.read()
    if tickers_df.empty:
        return []
    if symbols is not None:
        tickers_df = tickers_df[tickers_df["symbol"].isin(set(symbols))]
    return list(
        zip(tickers_df["symbol"], tickers_df["exchange"], tickers_df["delisted"], strict=True)
    )


def _is_delisted(value: object) -> bool:
    return value is True


def _build_symbol_plans(
    ingest_targets: list[tuple[str, str, bool]],
    checkpoint_state: dict[str, dict[str, Any]],
    status_by_key: dict[tuple[str, str], dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    plans: dict[str, dict[str, Any]] = {}
    for symbol, exchange, ticker_delisted in ingest_targets:
        plans[symbol] = {
            "exchange": exchange,
            "ticker_delisted": _is_delisted(ticker_delisted),
            "checkpoint_status": checkpoint_state.get(symbol, {}).get("status", PENDING),
            "last_attempted_at": checkpoint_state.get(symbol, {}).get("last_attempted_at"),
            "status_row": status_by_key.get((symbol, exchange)),
        }
    return plans


def _select_pending_symbols(
    plans: dict[str, dict[str, Any]],
    start: dt.date | None,
    end: dt.date | None,
) -> list[str]:
    pending_symbols: list[str] = []
    for symbol, plan in plans.items():
        status_row = plan["status_row"]
        status_delisted = (
            _is_delisted(status_row.get("delisted")) if status_row is not None else False
        )
        if status_delisted:
            continue
        if plan["ticker_delisted"] and not status_delisted:
            pending_symbols.append(symbol)
            continue
        if plan["checkpoint_status"] == PENDING:
            pending_symbols.append(symbol)
            continue
        if plan["checkpoint_status"] == DONE and _needs_refetch(status_row, start, end):
            pending_symbols.append(symbol)
    return pending_symbols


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

    equities_df = _eod_rows_to_df(symbol, exchange, rows) if rows else None
    status_row: dict[str, Any] | None = None
    if rows:
        pulled_df = pd.DataFrame(rows)
        pulled_dates = pd.to_datetime(pulled_df["date"]).dt.date
        pulled_start = pulled_dates.min()
        pulled_end = pulled_dates.max()
        if existing_status is None:
            widened_start = pulled_start
            widened_end = pulled_end
        else:
            widened_start = min(existing_status["start_date"], pulled_start)
            widened_end = max(existing_status["end_date"], pulled_end)
        status_row = {
            "symbol": symbol,
            "exchange": exchange,
            "start_date": widened_start,
            "end_date": widened_end,
            "delisted": True if ticker_delisted else None,
        }
    elif ticker_delisted:
        # No rows at all (e.g. truly no price history ever) — still record a
        # status row so this symbol stops being force-selected every run.
        today = dt.datetime.now(dt.UTC).date()
        fallback_start = existing_status["start_date"] if existing_status is not None else today
        fallback_end = existing_status["end_date"] if existing_status is not None else today
        status_row = {
            "symbol": symbol,
            "exchange": exchange,
            "start_date": fallback_start,
            "end_date": fallback_end,
            "delisted": True,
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
    """Pull one symbol without running a full ingest pass."""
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
    """
    if existing_status is None:
        return True
    if end is not None and existing_status["end_date"] < end:
        return True
    return start is not None and end is None and bool(existing_status["end_date"] < start)


def run_ingest(
    engine: Engine,
    client: EodhdClient,
    checkpoint_path: Path,
    rate_limiter: RateLimiter,
    schema: str | None = None,
    symbols: list[str] | None = None,
    start: dt.date | None = None,
    end: dt.date | None = None,
) -> dict[str, int]:
    """Run one ingest pass: pull EOD history for pending/under-covered symbols.

    `start`/`end` (optional) request a specific date range from the API
    for this pass. A symbol already marked DONE is skipped unless
    `start`/`end` fall outside the range already recorded for it in
    us_equities_ingest_status, in which case it's refetched to fill the gap.
    Symbols marked delisted in `us_equities_ingest_status` are never
    refetched again; newly delisted symbols get one final pull and are
    then marked delisted there forever. Each symbol's DB writes commit
    atomically, and the checkpoint is saved after each symbol.
    Bounded by the remaining daily call budget. Returns a summary of how
    many symbols were attempted/succeeded/failed this run.
    """
    checkpoint = IngestCheckpoint(checkpoint_path)
    ingest_targets = _resolve_ingest_targets(engine, schema=schema, symbols=symbols)
    state = checkpoint.sync_with_selected_symbols(
        [symbol for symbol, _exchange, _delisted in ingest_targets]
    )

    equities_table = UsEquitiesTable(engine, schema=schema, create_if_missing=True)
    ingest_status_table = UsEquitiesIngestStatusTable(engine, schema=schema, create_if_missing=True)

    status_df = ingest_status_table.read()
    status_by_key = {
        (row.symbol, row.exchange): {
            "start_date": row.start_date,
            "end_date": row.end_date,
            "delisted": getattr(row, "delisted", None),
        }
        for row in status_df.itertuples(index=False)
    }

    plans = _build_symbol_plans(ingest_targets, state, status_by_key)
    pending_symbols = _select_pending_symbols(plans, start, end)

    summary = {"attempted": 0, "succeeded": 0, "failed": 0}
    budget = rate_limiter.remaining_calls()

    for symbol in pending_symbols[:budget]:
        plan = plans[symbol]
        exchange = plan["exchange"]
        summary["attempted"] += 1
        now = dt.datetime.now(dt.UTC).isoformat()
        outcome = _pull_symbol(
            client,
            symbol,
            exchange,
            status_by_key.get((symbol, exchange)),
            start,
            end,
            plan["ticker_delisted"],
        )
        if outcome.succeeded:
            rate_limiter.record_calls(1)
            state[symbol] = {"status": DONE, "last_attempted_at": now}

            if outcome.equities_df is not None or outcome.status_row is not None:
                with engine.begin() as conn:
                    if outcome.equities_df is not None:
                        equities_table.upsert(outcome.equities_df, connection=conn)
                    if outcome.status_row is not None:
                        ingest_status_table.upsert(
                            pd.DataFrame([outcome.status_row]),
                            connection=conn,
                        )

            if outcome.status_row is not None:
                key = (symbol, exchange)
                status_by_key[key] = outcome.status_row

            summary["succeeded"] += 1
        else:
            state[symbol] = {"status": ERROR, "last_attempted_at": now, "error": outcome.error}
            summary["failed"] += 1

        checkpoint.save(state)

    return summary


def reset_ingest_state(checkpoint_path: Path) -> None:
    """Re-queue all known symbols as pending (for a full backfill re-run)."""
    IngestCheckpoint(checkpoint_path).reset()
