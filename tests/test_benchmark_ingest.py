from __future__ import annotations

import pandas as pd
import pytest
from sqlalchemy import Column, Integer, MetaData, Table, create_engine, select
from sqlalchemy.engine import Connection, Engine

from scripts.benchmark_ingest import _parse_symbols, _write_and_rollback


@pytest.mark.parametrize("fail", [False, True])
def test_benchmark_rolls_back_writes(monkeypatch: pytest.MonkeyPatch, fail: bool) -> None:
    engine = create_engine("sqlite://")
    table = Table("prices", MetaData(), Column("value", Integer))
    table.create(engine)

    class FakeEquities:
        def __init__(self, engine: Engine, schema: str) -> None:
            pass

        def upsert(self, frame: pd.DataFrame, connection: Connection) -> None:
            connection.execute(table.insert(), [{"value": value} for value in frame["value"]])
            if fail:
                raise RuntimeError("write failed")

    monkeypatch.setattr("scripts.benchmark_ingest.UsEquitiesTable", FakeEquities)
    if fail:
        with pytest.raises(RuntimeError, match="write failed"):
            _write_and_rollback(engine, pd.DataFrame([{"value": 1}]))
    else:
        assert _write_and_rollback(engine, pd.DataFrame([{"value": 1}])) >= 0

    with engine.connect() as conn:
        assert conn.execute(select(table)).all() == []


def test_benchmark_symbols_require_exchange_and_cannot_repeat() -> None:
    assert _parse_symbols("aapl:nasdaq,ibm:nyse") == [("AAPL", "NASDAQ"), ("IBM", "NYSE")]
    with pytest.raises(ValueError, match="SYMBOL:EXCHANGE"):
        _parse_symbols("AAPL")
    with pytest.raises(ValueError, match="Duplicate"):
        _parse_symbols("AAPL:NASDAQ,aapl:nasdaq")
