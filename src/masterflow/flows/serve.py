"""Serves the scheduled Medallion deployment (ORC-04). Run with: python -m masterflow.flows.serve"""
import os

from masterflow.flows.medallion_flow import medallion_pipeline

DEFAULT_INTERVAL_SECONDS = 300


def schedule_interval_seconds() -> int:
    """Schedule interval from MEDALLION_INTERVAL_SECONDS (default: every 5 minutes)."""
    try:
        value = int(os.getenv("MEDALLION_INTERVAL_SECONDS", DEFAULT_INTERVAL_SECONDS))
    except ValueError:
        return DEFAULT_INTERVAL_SECONDS
    return value if value > 0 else DEFAULT_INTERVAL_SECONDS


def main() -> None:
    medallion_pipeline.serve(name="medallion-scheduled", interval=schedule_interval_seconds())


if __name__ == "__main__":
    main()
