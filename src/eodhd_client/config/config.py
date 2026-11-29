"""Load the local EODHD API configuration."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from util.env import ENV_PATH  # noqa: F401  (imported for its .env-loading side effect)

# Config (the EODHD API token) lives outside the repo, so no
# secrets are committed to source control. The path itself comes from
# util/.env's EODHD_CONFIG_PATH.
DEFAULT_CONFIG_PATH = Path(os.environ.get("EODHD_CONFIG_PATH", default=""))


def load_config(path: Path | None = None) -> dict[str, Any]:
    """Load EODHD API config from a JSON file under EODHD_CONFIG_PATH.

    Expected keys: api_token.
    """
    config_path = path or DEFAULT_CONFIG_PATH
    if not config_path.exists():
        raise FileNotFoundError(
            f"EODHD config not found at {config_path}. Create it with key: api_token."
        )
    config: dict[str, Any] = json.loads(config_path.read_text(encoding="utf-8"))
    if not config.get("api_token"):
        raise ValueError(f"EODHD config at {config_path} is missing a non-empty 'api_token' value.")
    return config
