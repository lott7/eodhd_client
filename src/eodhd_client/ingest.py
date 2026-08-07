from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy.engine import Engine
from util.db import UsEquitiesTable, UsTickersTable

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


def _get_selected_symbols(engine: Engine, schema: str | None = None) -> list[str]:
    table = UsTickersTable(engine, schema=schema)
    return [row["symbol"] for row in table.read() if row["selected"]]


def _eod_rows_to_df(symbol: str, rows: list[dict[str, Any]]) -> pd.DataFrame:
    df = pd.DataFrame(rows).rename(columns={"date": "trade_date"})
    df["symbol"] = symbol
    return df[["symbol", "trade_date", "open", "high", "low", "close", "adjusted_close", "volume"]]


def run_ingest(
    engine: Engine,
    client: EodhdClient,
    checkpoint_path: Path,
    rate_limiter: RateLimiter,
    schema: str | None = None,
) -> dict[str, int]:
    """Run one ingest pass: pull EOD history for pending, selected symbols.

    Bounded by the remaining daily call budget. Returns a summary of how
    many symbols were attempted/succeeded/failed this run.
    """
    checkpoint = IngestCheckpoint(checkpoint_path)
    selected_symbols = _get_selected_symbols(engine, schema=schema)
    state = checkpoint.sync_with_selected_symbols(selected_symbols)

    pending_symbols = [symbol for symbol, record in state.items() if record["status"] == PENDING]
    equities_table = UsEquitiesTable(engine, schema=schema, create_if_missing=True)

    summary = {"attempted": 0, "succeeded": 0, "failed": 0}
    budget = rate_limiter.remaining_calls()

    for symbol in pending_symbols[:budget]:
        summary["attempted"] += 1
        now = dt.datetime.now(dt.UTC).isoformat()
        try:
            rows = client.get_eod_prices(symbol)
            rate_limiter.record_calls(1)
            equities_table.upsert(_eod_rows_to_df(symbol, rows))
            state[symbol] = {"status": DONE, "last_attempted_at": now}
            summary["succeeded"] += 1
        except EodhdApiError as exc:
            state[symbol] = {"status": ERROR, "last_attempted_at": now, "error": str(exc)}
            summary["failed"] += 1

    checkpoint.save(state)
    return summary


def reset_ingest_state(checkpoint_path: Path) -> None:
    """Re-queue all known symbols as pending (for a full backfill re-run)."""
    IngestCheckpoint(checkpoint_path).reset()
