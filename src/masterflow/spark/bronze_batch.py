"""Batch source of the Bronze layer: retail_raw rows enter the same contract as Kafka events (spec 008).

Each source row is serialised like a Kafka event and parsed by `parse_bronze`, so typing, quarantine and
the Bronze columns are identical; only `source` ('batch') and the synthetic Kafka coordinates differ.
Downstream layers (Silver, Gold) are shared.
"""
import json
import math
from datetime import datetime
from typing import Callable

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from masterflow.metadata.lineage import lineage_for
from masterflow.rules import pandas_rules
from masterflow.spark.bronze import EVENT_FIELDS, INT_FIELDS, BronzeResult, LayerStore, parse_bronze
from masterflow.utils.logging import bind_log_context, get_logger

logger = get_logger(__name__)

BATCH_TOPIC = "batch.retail_raw.transactions_raw"
BATCH_PARTITION = 0
BATCH_LAYER = "batch"  # layer name in metadata.pipeline_runs (BAT-04)


def _json_value(field: str, value):
    if value is None or (isinstance(value, float) and math.isnan(value)) or value is pd.NaT:
        return None
    if isinstance(value, (pd.Timestamp, datetime)):
        return value.isoformat()
    if hasattr(value, "item"):  # numpy scalar
        value = value.item()
    if field in INT_FIELDS and isinstance(value, float) and value.is_integer():
        return int(value)  # nullable integer columns arrive as floats
    return value


def to_payloads(source: pd.DataFrame) -> pd.DataFrame:
    """Return `event_id` + the JSON payload of every source row (deterministic, so reruns match)."""
    events = pandas_rules.add_event_ids(pandas_rules.normalize_columns(source))
    payloads = [
        json.dumps({f: _json_value(f, row.get(f)) for f in EVENT_FIELDS}, default=str)
        for row in events.assign(**{f: None for f in EVENT_FIELDS if f not in events.columns}).to_dict("records")
    ]
    return pd.DataFrame({"event_id": events["event_id"].to_numpy(), "payload": payloads})


def raw_records(spark: SparkSession, payloads: list[str], first_offset: int) -> DataFrame:
    """Kafka-shaped records (topic, partition, offset, timestamp, value) built entirely on the JVM.

    `spark.createDataFrame(list)` would map rows through Python on the executors, which only run
    JVM code in this stack (see docker-compose.yml). The payloads travel as one JSON-array literal
    that Spark itself explodes, so no Python worker is ever needed.
    """
    packed = F.lit(json.dumps(payloads))
    return (
        spark.range(1)
        .select(F.posexplode(F.from_json(packed, "array<string>")).alias("pos", "payload"))
        .select(
            F.lit(BATCH_TOPIC).alias("topic"),
            F.lit(BATCH_PARTITION).cast("int").alias("partition"),
            (F.col("pos").cast("long") + F.lit(first_offset)).alias("offset"),
            F.current_timestamp().alias("timestamp"),
            F.col("payload").cast("binary").alias("value"),
        )
    )


def _read(spark: SparkSession, path: str) -> DataFrame | None:
    try:
        return spark.read.option("mergeSchema", "true").parquet(path).filter(F.col("kafka_topic") == BATCH_TOPIC)
    except AnalysisException:
        return None


def run_bronze_batch(
    spark: SparkSession,
    *,
    extract: Callable[[], pd.DataFrame],
    store: LayerStore,
    bronze_path: str,
    quarantine_path: str,
) -> BronzeResult:
    """Append the source rows not yet in Bronze (matched by their deterministic `event_id`).

    Re-running over the same table writes nothing; new rows get the next free synthetic offsets.
    """
    run_id = store.start_run(BATCH_LAYER)
    unbind_log_context = bind_log_context(run_id=run_id, layer=BATCH_LAYER)
    try:
        rows = to_payloads(extract())
        bronze, quarantine = _read(spark, bronze_path), _read(spark, quarantine_path)

        known_ids = {r.event_id for r in bronze.select("event_id").collect()} if bronze is not None else set()
        known_payloads = {r.raw_payload for r in quarantine.select("raw_payload").collect()} \
            if quarantine is not None else set()
        offsets = [df.agg(F.max("kafka_offset")).first()[0] for df in (bronze, quarantine) if df is not None]
        next_offset = max([o for o in offsets if o is not None], default=-1) + 1

        fresh = rows[~rows["event_id"].isin(known_ids) & ~rows["payload"].isin(known_payloads)]
        fresh = fresh.sort_values("event_id").reset_index(drop=True)
        if fresh.empty:
            logger.info("Batch run %s: no new source rows", run_id)
            store.complete_layer_run(run_id, 0, 0, 0, 0, watermark=None, lineage=lineage_for(BATCH_LAYER))
            return BronzeResult(run_id, 0, 0, 0)

        raw = raw_records(spark, list(fresh["payload"]), next_offset)
        valid, rejected = parse_bronze(raw, run_id, source="batch")
        valid, rejected = valid.cache(), rejected.cache()
        rows_out, rows_rejected = valid.count(), rejected.count()
        if rows_out:
            valid.write.mode("append").partitionBy("ingestion_date").parquet(bronze_path)
        if rows_rejected:
            rejected.write.mode("append").partitionBy("ingestion_date").parquet(quarantine_path)

        store.complete_layer_run(run_id, len(fresh), rows_out, rows_rejected, 0, watermark=None,
                                 lineage=lineage_for(BATCH_LAYER))
        logger.info("Batch run %s: in=%d out=%d rejected=%d", run_id, len(fresh), rows_out, rows_rejected)
        return BronzeResult(run_id, len(fresh), rows_out, rows_rejected)
    except Exception:
        store.fail_run(run_id)
        raise
    finally:
        unbind_log_context()
