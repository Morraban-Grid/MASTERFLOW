"""Prefect flow: orchestrates the Bronze -> Silver -> Gold Spark jobs (spec 005).

Jobs are submitted with `spark-submit` to the Spark master from the runner container; nothing
requires access to the Docker socket (ORC-05). All settings come from environment variables (ORC-06).
"""
import os
import shutil
import socket
import subprocess
import time
from typing import Callable, Iterable

from prefect import flow, task

from masterflow.utils.logging import get_logger

logger = get_logger(__name__)

LAYERS = ("bronze", "silver", "gold")
BATCH_LAYER = "batch"  # retail_raw -> Bronze (spec 008); runs in its own flow, Silver picks its rows up by watermark
JOBS_SCRIPT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark", "jobs.py")
LAYER_TIMEOUT_SECONDS = 1800


def build_spark_submit_command(layer: str) -> list[str]:
    """Build the spark-submit command for a Medallion layer."""
    if layer not in (*LAYERS, BATCH_LAYER):
        raise ValueError(f"Unknown Medallion layer: {layer}")
    command = [
        os.getenv("SPARK_SUBMIT", shutil.which("spark-submit") or "spark-submit"),
        "--master", os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"),
        "--conf", f"spark.driver.host={os.getenv('SPARK_DRIVER_HOST', socket.gethostname())}",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", f"spark.driver.port={os.getenv('SPARK_DRIVER_PORT', '7078')}",
        "--conf", f"spark.blockManager.port={os.getenv('SPARK_BLOCKMANAGER_PORT', '7079')}",
        "--conf", f"spark.executor.memory={os.getenv('SPARK_EXECUTOR_MEMORY', '1g')}",
        "--conf", f"spark.cores.max={os.getenv('SPARK_CORES_MAX', '2')}",
    ]
    jars = os.getenv("SPARK_JARS")
    if jars:
        command += ["--jars", jars]
    return command + [JOBS_SCRIPT, layer]


def run_pipeline(
    layers: Iterable[str],
    run_layer: Callable[[str], object],
    on_failure: Callable[[str, BaseException], None],
    on_success: Callable[[str, float], None] | None = None,
) -> list[str]:
    """Run layers in order. A failure stops downstream layers (ORC-03) and is re-raised.

    `on_failure` records the failure; its own errors never mask the original one.
    `on_success(layer, seconds)` reports a completed layer (e.g. metrics, OBS-02); it can never
    break the pipeline either.
    """
    completed: list[str] = []
    for layer in layers:
        started = time.monotonic()
        try:
            run_layer(layer)
        except Exception as exc:
            try:
                on_failure(layer, exc)
            except Exception:  # noqa: BLE001 - keep the original error
                logger.exception("Could not record the failure of layer %s", layer)
            raise
        completed.append(layer)
        if on_success is not None:
            try:
                on_success(layer, time.monotonic() - started)
            except Exception:  # noqa: BLE001 - monitoring must not fail a successful layer
                logger.exception("Could not report the metrics of layer %s", layer)
    return completed


def mark_open_runs_failed(layer: str, exc: BaseException) -> None:
    """Close runs left as `running` (e.g. JVM killed before the job could record its failure)."""
    from masterflow.connections.postgres import get_masterflow_engine
    from masterflow.metadata.store import PostgresMetadataStore

    closed = PostgresMetadataStore(get_masterflow_engine()).fail_open_runs(layer)
    logger.error("Layer %s failed (%s); %d open run(s) marked failed", layer, exc, closed)


def report_layer_metrics(layer: str, seconds: float) -> None:
    """Push the duration and row counts of the layer's last successful run to the Pushgateway."""
    from masterflow.connections.postgres import get_masterflow_engine
    from masterflow.metadata.store import PostgresMetadataStore
    from masterflow.observability.metrics import push_run_metrics

    summary = PostgresMetadataStore(get_masterflow_engine()).get_last_run_summary(layer)
    if summary is None:
        return
    push_run_metrics(layer, seconds, summary["rows_in"], summary["rows_out"], summary["rows_rejected"])


@task(retries=1, retry_delay_seconds=30, timeout_seconds=LAYER_TIMEOUT_SECONDS)
def spark_layer(layer: str) -> str:
    logger.info("Submitting %s layer", layer)
    subprocess.run(build_spark_submit_command(layer), check=True, timeout=LAYER_TIMEOUT_SECONDS)
    return layer


@flow(name="medallion-pipeline")
def medallion_pipeline() -> list[str]:
    return run_pipeline(LAYERS, run_layer=spark_layer, on_failure=mark_open_runs_failed,
                        on_success=report_layer_metrics)


@flow(name="batch-ingest")
def batch_ingest() -> list[str]:
    """Land new retail_raw rows in Bronze as a second source (spec 008, BAT-01)."""
    return run_pipeline((BATCH_LAYER,), run_layer=spark_layer, on_failure=mark_open_runs_failed,
                        on_success=report_layer_metrics)


if __name__ == "__main__":
    medallion_pipeline()
