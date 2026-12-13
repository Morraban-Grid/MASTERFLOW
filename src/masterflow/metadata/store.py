"""PostgreSQL-backed metadata store: run tracking and Kafka offset checkpoints."""
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from masterflow.metadata.lineage import Edge


def _record_lineage(conn: Connection, run_id: int, lineage: list[Edge] | None) -> None:
    """Register the datasets (once) and one lineage edge per run, inside the caller's transaction."""
    for source, target in lineage or []:
        ids = []
        for dataset in (source, target):
            ids.append(conn.execute(
                text("INSERT INTO metadata.datasets (name, layer, location) VALUES (:n, :l, :loc) "
                     "ON CONFLICT (name) DO UPDATE SET layer = EXCLUDED.layer, location = EXCLUDED.location "
                     "RETURNING dataset_id"),
                {"n": dataset.name, "l": dataset.layer, "loc": dataset.location},
            ).scalar_one())
        conn.execute(
            text("INSERT INTO metadata.lineage (run_id, source_dataset_id, target_dataset_id) VALUES (:r, :s, :t)"),
            {"r": run_id, "s": ids[0], "t": ids[1]},
        )


class PostgresMetadataStore:
    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def get_committed(self, topic: str) -> dict[int, int]:
        with self.engine.connect() as conn:
            rows = conn.execute(
                text("SELECT partition_id, last_committed_offset FROM metadata.kafka_offsets WHERE topic = :t"),
                {"t": topic},
            )
            return {r.partition_id: r.last_committed_offset for r in rows}

    def start_run(self, layer: str) -> int:
        with self.engine.begin() as conn:
            return conn.execute(
                text("INSERT INTO metadata.pipeline_runs (pipeline, layer, status) "
                     "VALUES (:layer, :layer, 'running') RETURNING run_id"),
                {"layer": layer},
            ).scalar_one()

    def complete_run(self, run_id: int, topic: str, new_offsets: dict[int, int],
                     rows_in: int, rows_out: int, rows_rejected: int,
                     lineage: list[Edge] | None = None) -> None:
        """Commit offsets, record lineage and close the run in a single transaction (MET-06)."""
        with self.engine.begin() as conn:
            updated = conn.execute(
                text("UPDATE metadata.pipeline_runs SET status = 'succeeded', rows_in = :i, rows_out = :o, "
                     "rows_rejected = :r, finished_at = now() WHERE run_id = :id"),
                {"i": rows_in, "o": rows_out, "r": rows_rejected, "id": run_id},
            ).rowcount
            if updated != 1:
                raise LookupError(f"Unknown run_id: {run_id}")
            for partition, offset in new_offsets.items():
                conn.execute(
                    text("INSERT INTO metadata.kafka_offsets (topic, partition_id, last_committed_offset) "
                         "VALUES (:t, :p, :o) ON CONFLICT (topic, partition_id) DO UPDATE SET "
                         "last_committed_offset = GREATEST(metadata.kafka_offsets.last_committed_offset, EXCLUDED.last_committed_offset), "
                         "updated_at = now()"),
                    {"t": topic, "p": partition, "o": offset},
                )
            _record_lineage(conn, run_id, lineage)

    def get_watermark(self, layer: str) -> int:
        """Highest upstream run_id already processed by `layer` (0 if none)."""
        with self.engine.connect() as conn:
            return int(conn.execute(
                text("SELECT COALESCE(MAX(watermark), 0) FROM metadata.pipeline_runs "
                     "WHERE layer = :layer AND status = 'succeeded'"),
                {"layer": layer},
            ).scalar_one())

    def complete_layer_run(self, run_id: int, rows_in: int, rows_out: int, rows_rejected: int,
                           rows_duplicates: int = 0, watermark: int | None = None,
                           lineage: list[Edge] | None = None) -> None:
        """Close a run of a layer that tracks a watermark, recording its lineage atomically."""
        with self.engine.begin() as conn:
            updated = conn.execute(
                text("UPDATE metadata.pipeline_runs SET status = 'succeeded', rows_in = :i, rows_out = :o, "
                     "rows_rejected = :r, rows_duplicates = :d, watermark = :w, finished_at = now() "
                     "WHERE run_id = :id"),
                {"i": rows_in, "o": rows_out, "r": rows_rejected, "d": rows_duplicates, "w": watermark, "id": run_id},
            ).rowcount
            if updated != 1:
                raise LookupError(f"Unknown run_id: {run_id}")
            _record_lineage(conn, run_id, lineage)

    def record_quality_results(self, run_id: int, results: list) -> None:
        """Store the outcome of every data quality expectation of a run (spec 010)."""
        if not results:
            return
        with self.engine.begin() as conn:
            conn.execute(
                text("INSERT INTO metadata.quality_results (run_id, suite, expectation, severity, success, observed, failed) "
                     "VALUES (:run_id, :suite, :expectation, :severity, :success, :observed, :failed)"),
                [{"run_id": run_id, "suite": r.suite, "expectation": r.expectation, "severity": r.severity,
                  "success": r.success, "observed": r.observed, "failed": r.failed} for r in results],
            )

    def fail_run(self, run_id: int) -> None:
        with self.engine.begin() as conn:
            conn.execute(
                text("UPDATE metadata.pipeline_runs SET status = 'failed', finished_at = now() WHERE run_id = :id"),
                {"id": run_id},
            )

    def get_last_run_summary(self, layer: str) -> dict[str, int] | None:
        """Row counts of the latest succeeded run of `layer` (None if there is none yet)."""
        with self.engine.connect() as conn:
            row = conn.execute(
                text("SELECT rows_in, rows_out, rows_rejected FROM metadata.pipeline_runs "
                     "WHERE layer = :layer AND status = 'succeeded' ORDER BY run_id DESC LIMIT 1"),
                {"layer": layer},
            ).one_or_none()
        if row is None:
            return None
        return {"rows_in": row.rows_in or 0, "rows_out": row.rows_out or 0, "rows_rejected": row.rows_rejected or 0}

    def fail_open_runs(self, layer: str) -> int:
        """Mark runs of `layer` still `running` as failed; returns how many were closed."""
        with self.engine.begin() as conn:
            return conn.execute(
                text("UPDATE metadata.pipeline_runs SET status = 'failed', finished_at = now() "
                     "WHERE layer = :layer AND status = 'running'"),
                {"layer": layer},
            ).rowcount
