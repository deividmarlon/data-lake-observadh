import logging
import os
from typing import Optional


DEFAULT_FORMAT = (
    "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)


def get_logger(
    name: str,
    level: Optional[int] = None,
) -> logging.Logger:

    logger = logging.getLogger(name)

    if logger.handlers:
        return logger

    log_level = level or _get_default_level()
    logger.setLevel(log_level)

    handler = logging.StreamHandler()
    formatter = logging.Formatter(DEFAULT_FORMAT)
    handler.setFormatter(formatter)

    logger.addHandler(handler)
    logger.propagate = False

    return logger


def _get_default_level() -> int:
    return getattr(
        logging,
        os.getenv("LOG_LEVEL", "INFO").upper(),
        logging.INFO,
    )
