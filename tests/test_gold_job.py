"""GLD-01..04: incremental Gold job (Silver -> MinIO + PostgreSQL publication) with fakes."""
from datetime import date

import pytest

pytest.importorskip("pyspark")

from masterflow.spark.gold import run_gold_incremental  # noqa: E402

SILVER_SCHEMA = (
    "event_id string, customer_id int, product_category string, store_location string, "
    "quantity int, total_amount double, transaction_day date, silver_run_id long"
)
D10, D11, D12 = date(2026, 12, 10), date(2026, 12, 11), date(2026, 12, 12)


class FakeStore:
    def __init__(self):
        self.watermark, self.runs, self._next, self.lineage = 0, {}, 1, None

    def get_watermark(self, layer):
        return self.watermark

    def start_run(self, layer):
        rid, self._next = self._next, self._next + 1
        self.runs[rid] = {"status": "running"}
        return rid

    def complete_layer_run(self, run_id, rows_in, rows_out, rows_rejected, rows_duplicates=0, watermark=None, lineage=None):
        self.lineage = sorted((src.name, tgt.name) for src, tgt in lineage or [])
        if watermark is not None:
            self.watermark = max(self.watermark, watermark)
        self.runs[run_id] = dict(status="succeeded", rows_in=rows_in, rows_out=rows_out)

    def fail_run(self, run_id):
        self.runs[run_id]["status"] = "failed"


class FakePublisher:
    """Mimics idempotent upserts keyed on the grain."""

    def __init__(self, fail=False):
        self.daily, self.customers, self.fail = {}, {}, fail
        self.daily_calls = []

    def upsert_daily_sales(self, rows):
        if self.fail:
            raise ConnectionError("postgres down")
        self.daily_calls.append({r["transaction_day"] for r in rows})
        for r in rows:
            self.daily[(r["transaction_day"], r["product_category"], r["store_location"])] = r

    def upsert_customer_summary(self, rows):
        for r in rows:
            self.customers[r["customer_id"]] = r


@pytest.fixture
def env(spark, tmp_path):
    paths = {"silver_path": str(tmp_path / "silver"), "gold_path": str(tmp_path / "gold")}
    store, publisher = FakeStore(), FakePublisher()

    def add_silver(*rows):
        spark.createDataFrame(list(rows), SILVER_SCHEMA).write.mode("append").partitionBy("transaction_day").parquet(paths["silver_path"])

    def run(publisher_=None, store_=None):
        return run_gold_incremental(spark, store=store_ or store, publisher=publisher_ or publisher, **paths)

    def read_gold(name):
        return spark.read.parquet(f"{paths['gold_path']}/{name}")

    return store, publisher, add_silver, run, read_gold


def _srow(event_id, customer, day, total, run_id, category="Toys", store="Lima", quantity=1):
    return (event_id, customer, category, store, quantity, total, day, run_id)


def test_GLD_03_publishes_to_minio_and_postgres(spark, env):
    store, pub, add_silver, run, read_gold = env
    add_silver(_srow("a", 1, D10, 100.0, 1), _srow("b", 2, D10, 50.0, 1))
    result = run()

    assert result.days_recomputed == 1 and store.watermark == 1
    assert read_gold("daily_sales").collect()[0].revenue == pytest.approx(150.0)
    assert read_gold("customer_summary").count() == 2
    assert pub.daily[(D10, "Toys", "Lima")]["revenue"] == pytest.approx(150.0)
    assert set(pub.customers) == {1, 2}


def test_GLD_01_only_affected_days_are_recomputed(spark, env):
    store, pub, add_silver, run, read_gold = env
    add_silver(_srow("a", 1, D10, 100.0, 1), _srow("b", 1, D11, 40.0, 1))
    run()
    add_silver(_srow("c", 2, D12, 10.0, 2))
    run()
    assert pub.daily_calls == [{D10, D11}, {D12}]
    assert read_gold("daily_sales").count() == 3


def test_GLD_01_late_data_for_an_old_day_recomputes_the_whole_day(spark, env):
    store, pub, add_silver, run, read_gold = env
    add_silver(_srow("a", 1, D10, 100.0, 1), _srow("b", 1, D11, 40.0, 1))
    run()
    add_silver(_srow("late", 2, D10, 25.0, 2))  # arrives later, belongs to D10
    run()

    assert pub.daily_calls[-1] == {D10}
    day10 = [r for r in read_gold("daily_sales").collect() if r.transaction_day == D10]
    assert len(day10) == 1 and day10[0].revenue == pytest.approx(125.0) and day10[0].transactions == 2
    assert pub.daily[(D11, "Toys", "Lima")]["revenue"] == pytest.approx(40.0)  # untouched day preserved
    assert pub.customers[1]["orders"] == 2  # customer 1 history spans D10 and D11


def test_GLD_01_GLD_04_rerun_without_new_silver_changes_nothing(spark, env):
    store, pub, add_silver, run, read_gold = env
    add_silver(_srow("a", 1, D10, 100.0, 1))
    run()
    before = (sorted(tuple(r) for r in read_gold("daily_sales").collect()), dict(pub.daily), dict(pub.customers))

    result = run()
    assert result.days_recomputed == 0
    after = (sorted(tuple(r) for r in read_gold("daily_sales").collect()), dict(pub.daily), dict(pub.customers))
    assert before == after


def test_GLD_04_retry_after_publication_failure_is_idempotent(spark, env):
    store, pub, add_silver, run, read_gold = env
    add_silver(_srow("a", 1, D10, 100.0, 1))
    with pytest.raises(ConnectionError):
        run(publisher_=FakePublisher(fail=True))
    assert store.watermark == 0 and list(store.runs.values())[-1]["status"] == "failed"

    run()  # retry recomputes the same days
    assert store.watermark == 1
    assert read_gold("daily_sales").count() == 1 and len(pub.daily) == 1


def test_GLD_02_reconciliation_failure_aborts_the_run(spark, env, monkeypatch):
    store, pub, add_silver, run, read_gold = env
    add_silver(_srow("a", 1, D10, 100.0, 1))
    import masterflow.spark.gold as gold

    monkeypatch.setattr(gold, "reconcile_daily_sales", lambda silver, daily: [D10])
    with pytest.raises(ValueError, match="reconcil"):
        run()
    assert pub.daily == {} and store.watermark == 0


def test_MET_03_gold_run_reports_its_lineage_even_without_new_data(spark, env):
    store, pub, add_silver, run, read_gold = env
    expected = sorted([
        ("silver.transactions", "gold.daily_sales"), ("silver.transactions", "gold.customer_summary"),
        ("gold.daily_sales", "warehouse.gold.daily_sales"), ("gold.customer_summary", "warehouse.gold.customer_summary"),
    ])
    add_silver(_srow("a", 1, D10, 100.0, 1))
    run()
    assert store.lineage == expected
    store.lineage = None
    run()  # nothing new
    assert store.lineage == expected
