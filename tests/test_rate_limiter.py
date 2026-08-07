from __future__ import annotations

import datetime as dt
from pathlib import Path

from eodhd_client.rate_limiter import RateLimiter


def test_full_budget_when_no_state_file(tmp_path: Path) -> None:
    limiter = RateLimiter(tmp_path / "state.json", daily_budget=20)
    assert limiter.remaining_calls() == 20


def test_budget_decreases_after_recording_calls(tmp_path: Path) -> None:
    limiter = RateLimiter(tmp_path / "state.json", daily_budget=20)
    limiter.record_calls(5)
    assert limiter.remaining_calls() == 15


def test_budget_never_goes_negative(tmp_path: Path) -> None:
    limiter = RateLimiter(tmp_path / "state.json", daily_budget=3)
    limiter.record_calls(10)
    assert limiter.remaining_calls() == 0


def test_budget_resets_on_new_day(tmp_path: Path, monkeypatch: object) -> None:
    limiter = RateLimiter(tmp_path / "state.json", daily_budget=20)
    limiter.record_calls(20)
    assert limiter.remaining_calls() == 0

    class _FixedDatetime(dt.datetime):
        @classmethod
        def now(cls, tz: dt.tzinfo | None = None) -> _FixedDatetime:
            return cls(2099, 1, 1, tzinfo=tz)

    monkeypatch.setattr("eodhd_client.rate_limiter.dt.datetime", _FixedDatetime)  # type: ignore[attr-defined]
    assert limiter.remaining_calls() == 20
