"""Pipeline run metrics, pushed to a Prometheus Pushgateway after each successful layer run (OBS-02).

Batch jobs are short-lived, so Prometheus cannot scrape them: each run pushes its own metrics.
All three metrics are gauges holding the values of the last successful run of the layer
(`masterflow_rows_total` keeps the name required by the spec, but it is not a cumulative counter:
the Pushgateway keeps the last pushed value).
"""
import os
import time

from prometheus_client import CollectorRegistry, Gauge, pushadd_to_gateway

from masterflow.utils.logging import get_logger

logger = get_logger(__name__)

JOB = "masterflow_pipeline"
PUSH_TIMEOUT_SECONDS = 5


def build_registry(
    duration_seconds: float, rows_in: int, rows_out: int, rows_rejected: int, now: float | None = None
) -> CollectorRegistry:
    """Build the metrics of one successful run (the `layer` label comes from the push grouping key)."""
    registry = CollectorRegistry()
    Gauge("masterflow_run_duration_seconds", "Duration of the last successful run.", registry=registry).set(duration_seconds)
    rows = Gauge("masterflow_rows_total", "Rows of the last successful run by kind.", ["kind"], registry=registry)
    rows.labels(kind="in").set(rows_in)
    rows.labels(kind="out").set(rows_out)
    rows.labels(kind="rejected").set(rows_rejected)
    Gauge("masterflow_last_success_timestamp", "Unix time of the last successful run.", registry=registry).set(
        time.time() if now is None else now
    )
    return registry


def push_run_metrics(
    layer: str, duration_seconds: float, rows_in: int, rows_out: int, rows_rejected: int,
    gateway: str | None = None,
) -> bool:
    """Push the metrics of a successful run. Never raises: monitoring must not break a pipeline.

    Uses POST (push-add) with one group per layer, so a layer only replaces its own metrics.
    Returns True when the metrics were delivered.
    """
    gateway = gateway or os.getenv("PUSHGATEWAY_URL")
    if not gateway:
        return False
    try:
        pushadd_to_gateway(
            gateway, job=JOB, grouping_key={"layer": layer}, timeout=PUSH_TIMEOUT_SECONDS,
            registry=build_registry(duration_seconds, rows_in, rows_out, rows_rejected),
        )
    except Exception as exc:  # noqa: BLE001 - any failure here must stay non-fatal
        logger.warning("Could not push %s metrics to the Pushgateway: %s", layer, exc)
        return False
    return True


QUALITY_JOB = "masterflow_quality"


def push_quality_metrics(layer: str, failed_expectations: int, gateway: str | None = None) -> bool:
    """Push the number of failed data quality expectations of a layer (spec 010). Never raises."""
    gateway = gateway or os.getenv("PUSHGATEWAY_URL")
    if not gateway:
        return False
    registry = CollectorRegistry()
    Gauge("masterflow_dq_failed_expectations", "Failed data quality expectations of the last run.",
          registry=registry).set(failed_expectations)
    try:
        pushadd_to_gateway(gateway, job=QUALITY_JOB, grouping_key={"layer": layer},
                           timeout=PUSH_TIMEOUT_SECONDS, registry=registry)
    except Exception as exc:  # noqa: BLE001 - monitoring must not break a pipeline
        logger.warning("Could not push %s quality metrics to the Pushgateway: %s", layer, exc)
        return False
    return True
