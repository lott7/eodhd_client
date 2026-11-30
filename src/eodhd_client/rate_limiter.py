"""Track the daily EODHD API call budget."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any


class RateLimiter:
    """Track a persisted daily API call budget.

    State is kept in a local JSON file, not the SQL DB, so operational state stays separate
    from clean research data. The budget resets when the UTC calendar day changes.
    The default of 20 calls per day is the free tier. Pass a different `daily_budget` on a
    paid plan.
    """

    def __init__(self, state_path: Path, daily_budget: int = 20) -> None:
        """Initialize the state file and daily call budget.

        Args:
            state_path: JSON file that holds the day and calls used. It need not exist yet.
            daily_budget: Maximum API calls per UTC day.
        """
        self.state_path = state_path
        self.daily_budget = daily_budget

    def _load(self) -> dict[str, Any]:
        if not self.state_path.exists():
            return {"date": None, "calls_used": 0}
        return dict(json.loads(self.state_path.read_text(encoding="utf-8")))

    def _save(self, state: dict[str, Any]) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.state_path.write_text(json.dumps(state), encoding="utf-8")

    def _today(self) -> str:
        return dt.datetime.now(dt.UTC).date().isoformat()

    def remaining_calls(self) -> int:
        """Return the remaining calls in the current UTC day.

        Returns:
            Calls left today, never below zero.
        """
        state = self._load()
        if state.get("date") != self._today():
            return self.daily_budget
        return max(0, self.daily_budget - int(state.get("calls_used", 0)))

    def record_calls(self, count: int = 1) -> None:
        """Record calls against the current UTC day's budget.

        Args:
            count: Number of API calls to add to today's total.
        """
        state = self._load()
        today = self._today()
        if state.get("date") != today:
            state = {"date": today, "calls_used": 0}
        state["calls_used"] = int(state.get("calls_used", 0)) + count
        self._save(state)
