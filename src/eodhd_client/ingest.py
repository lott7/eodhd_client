from __future__ import annotations

import datetime as dt
import json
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


class IngestCheckpoint:
    """Local checkpoint of per-symbol ingest status (pending/done/error).

    Kept in a local JSON file (gitignored), NOT the SQL DB — this is
    operational/progress state, not clean research data.
    """

    def __init__(self, state_path: Path) -> None:
        self.state_path = state_path

    def load(self) -> dict[str, dict[str, Any]]:
        if not self.state_path.exists():
            return {}
        return dict(json.loads(self.state_path.read_text(encoding="utf-8")))

    def save(self, state: dict[str, dict[str, Any]]) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.state_path.write_text(json.dumps(state, default=str), encoding="utf-8")

    def sync_with_selected_symbols(self, selected_symbols: list[str]) -> dict[str, dict[str, Any]]:
        """Re-seed the checkpoint from the current selected-symbol set.

        Newly-selected symbols are added as pending; symbols no longer
        selected are dropped entirely (they stop being ingested).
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
) -> list[tuple[str, str]]:
    table = UsTickersTable(engine, schema=schema)
    tickers_df = table.read()
    if tickers_df.empty:
        return []
    active_df = tickers_df[~tickers_df["delisted"].fillna(False).astype(bool)]
    if symbols is not None:
        active_df = active_df[active_df["symbol"].isin(set(symbols))]
    return list(zip(active_df["symbol"], active_df["exchange"], strict=True))


def _eod_rows_to_df(symbol: str, exchange: str, rows: list[dict[str, Any]]) -> pd.DataFrame:
    df = pd.DataFrame(rows).rename(columns={"date": "trade_date"})
    df["symbol"] = symbol
    df["exchange"] = exchange
    df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.date
    return df[
        [
            "symbol",
            "exchange",
            "trade_date",
            "open",
            "high",
            "low",
            "close",
            "adjusted_close",
            "volume",
        ]
    ]


def run_ingest(
    engine: Engine,
    client: EodhdClient,
    checkpoint_path: Path,
    rate_limiter: RateLimiter,
    schema: str | None = None,
    symbols: list[str] | None = None,
) -> dict[str, int]:
    """Run one ingest pass: pull EOD history for pending, active symbols.

    Bounded by the remaining daily call budget. Returns a summary of how
    many symbols were attempted/succeeded/failed this run.
    """
    checkpoint = IngestCheckpoint(checkpoint_path)
    ingest_targets = _resolve_ingest_targets(engine, schema=schema, symbols=symbols)
    state = checkpoint.sync_with_selected_symbols([symbol for symbol, _exchange in ingest_targets])

    pending_symbols = [symbol for symbol, record in state.items() if record["status"] == PENDING]
    equities_table = UsEquitiesTable(engine, schema=schema, create_if_missing=True)
    ingest_status_table = UsEquitiesIngestStatusTable(engine, schema=schema, create_if_missing=True)

    status_df = ingest_status_table.read()
    status_by_key = {
        (row.symbol, row.exchange): {"start_date": row.start_date, "end_date": row.end_date}
        for row in status_df.itertuples(index=False)
    }

    summary = {"attempted": 0, "succeeded": 0, "failed": 0}
    budget = rate_limiter.remaining_calls()
    status_updates: dict[tuple[str, str], dict[str, Any]] = {}
    equities_frames: list[pd.DataFrame] = []

    target_map = {symbol: exchange for symbol, exchange in ingest_targets}

    for symbol in pending_symbols[:budget]:
        exchange = target_map.get(symbol)
        if exchange is None:
            continue
        summary["attempted"] += 1
        now = dt.datetime.now(dt.UTC).isoformat()
        try:
            rows = client.get_eod_prices(symbol)
            rate_limiter.record_calls(1)
            if rows:
                equities_frames.append(_eod_rows_to_df(symbol, exchange, rows))
                pulled_df = pd.DataFrame(rows)
                pulled_dates = pd.to_datetime(pulled_df["date"]).dt.date
                pulled_start = pulled_dates.min()
                pulled_end = pulled_dates.max()
                key = (symbol, exchange)
                existing_status = status_by_key.get(key)
                if existing_status is None:
                    start_date = pulled_start
                    end_date = pulled_end
                else:
                    start_date = min(existing_status["start_date"], pulled_start)
                    end_date = max(existing_status["end_date"], pulled_end)
                status_row = {
                    "symbol": symbol,
                    "exchange": exchange,
                    "start_date": start_date,
                    "end_date": end_date,
                }
                status_by_key[key] = status_row
                status_updates[key] = status_row
            state[symbol] = {"status": DONE, "last_attempted_at": now}
            summary["succeeded"] += 1
        except EodhdApiError as exc:
            state[symbol] = {"status": ERROR, "last_attempted_at": now, "error": str(exc)}
            summary["failed"] += 1

    checkpoint.save(state)
    # Single bulk upsert across all symbols pulled this pass, instead of one
    # upsert (temp-table create/insert/MERGE/drop round trip) per symbol.
    if equities_frames:
        equities_table.upsert(pd.concat(equities_frames, ignore_index=True))
    if status_updates:
        ingest_status_table.upsert(pd.DataFrame(status_updates.values()))
    return summary


def reset_ingest_state(checkpoint_path: Path) -> None:
    """Re-queue all known symbols as pending (for a full backfill re-run)."""
    IngestCheckpoint(checkpoint_path).reset()
