"""Compare EODHD history requests and SQL Server driver write times."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import time
from dataclasses import replace
from pathlib import Path

import pandas as pd
import requests
from sqlalchemy import select
from sqlalchemy.engine import Engine
from util.config import BACKEND_MSSQL_PYTHON, BACKEND_PYODBC, load_db_config
from util.db import UsEquitiesTable
from util.db.connection import create_db_engine

from eodhd_client.client import EodhdClient
from eodhd_client.ingest import _eod_rows_to_df


def _read_api_token(path: Path) -> str:
    name = path.name.lower()
    if name == ".env" or name.startswith(".env."):
        raise ValueError("The API config must be a JSON file, not a .env file")
    config = json.loads(path.read_text(encoding="utf-8"))
    token = config.get("api_token")
    if not isinstance(token, str) or not token:
        raise ValueError("The API config must contain a non-empty api_token")
    return token


def _parse_symbols(value: str) -> list[tuple[str, str]]:
    symbols = []
    for item in value.split(","):
        parts = item.strip().upper().split(":")
        if len(parts) != 2 or not all(parts):
            raise ValueError("Symbols must be comma-separated SYMBOL:EXCHANGE pairs")
        symbols.append((parts[0], parts[1]))
    if len(set(symbols)) != len(symbols):
        raise ValueError("Duplicate symbols are not allowed")
    return symbols


def _write_and_rollback(engine: Engine, frame: pd.DataFrame) -> float:
    table = UsEquitiesTable(engine, schema="dbo")
    with engine.connect() as conn:
        transaction = conn.begin()
        try:
            started = time.perf_counter()
            table.upsert(frame, connection=conn)
            elapsed = time.perf_counter() - started
        finally:
            transaction.rollback()
    return elapsed


def main() -> None:
    """Run a live comparison using API data and rolled-back database writes."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-config", type=Path, required=True, help="EODHD JSON config")
    parser.add_argument("--db-config", type=Path, required=True, help="SQL Server JSON config")
    parser.add_argument(
        "--symbols",
        default="AAPL:NASDAQ,MSFT:NASDAQ,IBM:NYSE",
        help="Comma-separated SYMBOL:EXCHANGE pairs",
    )
    args = parser.parse_args()
    symbols = _parse_symbols(args.symbols)
    db_config_name = args.db_config.name.lower()
    if db_config_name == ".env" or db_config_name.startswith(".env."):
        raise ValueError("The database config must be a JSON file, not a .env file")
    api_token = _read_api_token(args.api_config)
    db_config = load_db_config(args.db_config)
    engines: dict[str, Engine] = {}
    try:
        for backend in (BACKEND_MSSQL_PYTHON, BACKEND_PYODBC):
            engine = create_db_engine(replace(db_config, backend=backend))
            engines[backend] = engine
            table = UsEquitiesTable(engine, schema="dbo")
            with engine.connect() as conn:
                conn.execute(select(table.table).limit(0))

        print(
            f"API requests: {2 * len(symbols)} before retries; "
            "calls are not recorded in the ingest rate-limit file."
        )
        print("Database writes use dbo.us_equities and are rolled back.")
        client = EodhdClient(api_token=api_token)
        end = dt.date.today().isoformat()
        cases = (("full", None), ("from_1999", "1999-12-01"))
        sample = 0
        for index, (symbol, exchange) in enumerate(symbols):
            for label, start in cases if index % 2 == 0 else reversed(cases):
                started = time.perf_counter()
                try:
                    rows = client.get_eod_prices(symbol, exchange=exchange, from_=start, to=end)
                except requests.RequestException as exc:
                    raise RuntimeError(
                        f"EODHD connection failed for {symbol}: {type(exc).__name__}"
                    ) from None
                api_seconds = time.perf_counter() - started
                if not rows:
                    raise RuntimeError(f"No {label} price data returned for {symbol}")
                frame = _eod_rows_to_df(symbol, exchange, rows)
                print(f"{symbol} {label}: {len(rows)} rows; API {api_seconds:.3f}s")
                backends = tuple(engines)
                for backend in backends if sample % 2 == 0 else reversed(backends):
                    seconds = _write_and_rollback(engines[backend], frame)
                    print(f"  {backend}: database {seconds:.3f}s (rolled back)")
                sample += 1
    finally:
        for engine in engines.values():
            engine.dispose()


if __name__ == "__main__":
    main()
