"""Define local paths for EODHD logs and ingest state."""

from __future__ import annotations

from util.logging_config import EXTERNAL_LOG_ROOT

APP_ROOT = EXTERNAL_LOG_ROOT / "eodhd_client"
STATE_DIR = APP_ROOT / "state"
RATE_LIMIT_PATH = STATE_DIR / "rate_limit.json"
