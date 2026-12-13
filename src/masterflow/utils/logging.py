"""Centralized, structured (JSON) logging (OBS-05).

Every line is one JSON object with `timestamp`, `level`, `logger` and `message`, plus any
fields bound with `log_context` (typically `run_id` and `layer`), so logs can be filtered
per pipeline run.
"""
import contextvars
import json
import logging
import os
import sys
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Callable, Iterator

_context: contextvars.ContextVar[dict] = contextvars.ContextVar("log_context", default={})


def bind_log_context(**fields) -> Callable[[], None]:
    """Add fields to every log line of the current context; returns a function that undoes it."""
    token = _context.set({**_context.get(), **fields})
    return lambda: _context.reset(token)


@contextmanager
def log_context(**fields) -> Iterator[None]:
    """Context manager form of `bind_log_context`; contexts nest and are restored on exit."""
    reset = bind_log_context(**fields)
    try:
        yield
    finally:
        reset()


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            **_context.get(),
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str)  # json escapes newlines: one line per record


class _CurrentStderrHandler(logging.StreamHandler):
    """Writes to whatever `sys.stderr` is at emit time, so redirections keep working."""

    def __init__(self) -> None:
        logging.Handler.__init__(self)

    @property
    def stream(self):
        return sys.stderr


def get_logger(name: str) -> logging.Logger:
    """Return a JSON logger (level is controlled by the LOG_LEVEL env var)."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = _CurrentStderrHandler()
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())
        logger.propagate = False
    return logger
