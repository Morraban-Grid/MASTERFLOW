"""Reusable PostgreSQL connections built with SQLAlchemy and psycopg2."""
import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL, Engine

# Load environment variables from the .env file (if present)
load_dotenv()


def _require_env(name: str) -> str:
    """Return a required environment variable or fail with a clear message."""
    value = os.getenv(name)
    if value is None:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def _build_postgres_url(user: str, password: str, host: str, port: str, database: str) -> URL:
    """Build a SQLAlchemy URL (credentials are escaped safely by URL.create)."""
    return URL.create(
        drivername="postgresql+psycopg2",
        username=user,
        password=password,
        host=host,
        port=int(port),
        database=database,
    )


def _engine_from_prefix(prefix: str) -> Engine:
    url = _build_postgres_url(
        user=_require_env(f"{prefix}_DB_USER"),
        password=_require_env(f"{prefix}_DB_PASSWORD"),
        host=_require_env(f"{prefix}_DB_HOST"),
        port=_require_env(f"{prefix}_DB_PORT"),
        database=_require_env(f"{prefix}_DB_NAME"),
    )
    return create_engine(url, pool_pre_ping=True)


def get_retail_engine() -> Engine:
    """Engine for the source database (retail_raw)."""
    return _engine_from_prefix("RETAIL")


def get_masterflow_engine() -> Engine:
    """Engine for the target database (masterflow_db)."""
    return _engine_from_prefix("MASTERFLOW")
