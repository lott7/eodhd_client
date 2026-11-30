"""Configure logging for EODHD operations."""

from __future__ import annotations

import logging
from typing import cast

from util.logging_config import EXTERNAL_LOG_ROOT, configure_logging


def get_logger(level: str = "INFO") -> logging.Logger:
    r"""Configure and return the eodhd_client logger.

    Logs to <external_log_root>\eodhd_client\eodhd_client.log (rotating) plus the console.

    Args:
        level: Logging level name, such as "INFO" or "DEBUG".

    Returns:
        The configured logger.
    """
    return cast(
        logging.Logger,
        configure_logging("eodhd_client", log_dir=EXTERNAL_LOG_ROOT, level=level),
    )
