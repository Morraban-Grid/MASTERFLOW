"""Serves the scheduled deployments: the Medallion pipeline (ORC-04) and the batch ingestion (spec 008).

Run with: python -m masterflow.flows.serve
"""
import os

from prefect import serve

from masterflow.flows.medallion_flow import batch_ingest, medallion_pipeline

DEFAULT_INTERVAL_SECONDS = 300


def schedule_interval_seconds(variable: str = "MEDALLION_INTERVAL_SECONDS") -> int:
    """Schedule interval from an environment variable (default: every 5 minutes)."""
    try:
        value = int(os.getenv(variable, DEFAULT_INTERVAL_SECONDS))
    except ValueError:
        return DEFAULT_INTERVAL_SECONDS
    return value if value > 0 else DEFAULT_INTERVAL_SECONDS


def main() -> None:
    serve(
        medallion_pipeline.to_deployment(name="medallion-scheduled", interval=schedule_interval_seconds()),
        batch_ingest.to_deployment(name="batch-scheduled",
                                   interval=schedule_interval_seconds("BATCH_INTERVAL_SECONDS")),
    )


if __name__ == "__main__":
    main()
