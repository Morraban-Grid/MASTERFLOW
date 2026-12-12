"""Prefect flow: orchestrates the Bronze -> Silver -> Gold Spark jobs."""
import os
import subprocess

from prefect import flow, task

from masterflow.utils.logging import get_logger

logger = get_logger(__name__)

SPARK_PACKAGES = ",".join(
    [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        "org.apache.hadoop:hadoop-aws:3.3.4",
    ]
)


def build_spark_submit_command(layer: str) -> list[str]:
    """Build the spark-submit command for a Medallion layer."""
    return [
        "docker", "exec", os.getenv("SPARK_CONTAINER", "masterflow-spark-master"),
        "/opt/spark/bin/spark-submit",
        "--master", os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"),
        "--packages", SPARK_PACKAGES,
        "/opt/masterflow/src/masterflow/spark/jobs.py", layer,
    ]


@task(retries=1, retry_delay_seconds=30)
def run_layer(layer: str) -> str:
    logger.info("Running %s layer", layer)
    subprocess.run(build_spark_submit_command(layer), check=True)
    return layer


@flow(name="medallion-pipeline")
def medallion_pipeline() -> None:
    bronze = run_layer("bronze")
    silver = run_layer.with_options(name="run_silver")("silver", wait_for=[bronze])
    run_layer.with_options(name="run_gold")("gold", wait_for=[silver])


if __name__ == "__main__":
    medallion_pipeline()
