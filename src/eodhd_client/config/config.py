"""Load the local EODHD API configuration."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from util.env import ENV_PATH  # noqa: F401  (imported for its .env-loading side effect)

# The config file holds the EODHD API token. It lives outside the repo so the
# token is never committed. Its path comes from EODHD_CONFIG_PATH in util/.env.
DEFAULT_CONFIG_PATH = Path(os.environ.get("EODHD_CONFIG_PATH", default=""))


def load_config(path: Path | None = None) -> dict[str, Any]:
    """Load the EODHD API config from a JSON file.

    The file must contain a non-empty `api_token` key.

    Args:
        path: Config file to read. None uses the path from EODHD_CONFIG_PATH.

    Returns:
        The parsed config.

    Raises:
        FileNotFoundError: If the config file does not exist.
        ValueError: If `api_token` is missing or empty.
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
