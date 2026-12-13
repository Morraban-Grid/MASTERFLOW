"""BAT-AC1 / BAT-03: for a fixed dataset the batch output and the Silver output are identical."""
from datetime import datetime

import pandas as pd
import pytest

pytest.importorskip("pyspark")

from masterflow.spark.bronze_batch import run_bronze_batch  # noqa: E402
from masterflow.spark.silver import run_silver_incremental  # noqa: E402
from masterflow.transformers.transactions_transformer import TransactionsTransformer  # noqa: E402
from tests.test_bronze_batch import FakeStore  # noqa: E402

SHARED = ["event_id", "customer_id", "product_id", "product_category", "quantity", "price",
          "discount_applied", "payment_method", "store_location", "transaction_date", "total_amount",
          "transaction_day"]


def _pandas(df) -> pd.DataFrame:
    """Spark's toPandas needs distutils, which Python 3.12 no longer ships."""
    return pd.DataFrame([r.asDict() for r in df.collect()], columns=df.columns)


def _dataset() -> pd.DataFrame:
    base = dict(product_id="P1", payment_method="Cash", store_location="Lima", product_category="Toys")
    cases = [  # quantity, price, discount: valid, boundaries, half-up roundings and one of each rejection
        (2, 100.0, 10.0), (1, 19.99, 0.0), (3, 10.0, 100.0), (3, 0.33, 15.0), (1, 0.25, 50.0), (1, 1.15, 0.0),
        (7, 3.35, 12.5), (0, 10.0, 0.0), (1, 0.0, 0.0), (1, 10.0, 150.0), (1, 10.0, -1.0), (5, 2.675, 0.0),
    ]
    rows = [dict(base, customer_id=i + 1, quantity=q, price=p, discount_applied=d, total_amount=-1.0,
                 transaction_date=datetime(2026, 3, 1 + i % 5, 8 + i, 30)) for i, (q, p, d) in enumerate(cases)]
    return pd.DataFrame(rows)


def test_BAT_AC1_batch_output_equals_silver_output_on_all_shared_columns(spark, tmp_path):
    source = _dataset()
    batch_valid, batch_rejected = TransactionsTransformer().split(source)

    lake = {"bronze_path": str(tmp_path / "b"), "quarantine_path": str(tmp_path / "q")}
    run_bronze_batch(spark, extract=lambda: source, store=FakeStore(), **lake)
    run_silver_incremental(spark, store=FakeStore(), bronze_path=lake["bronze_path"],
                           silver_path=str(tmp_path / "s"), rejected_path=str(tmp_path / "r"))

    silver = _pandas(spark.read.parquet(str(tmp_path / "s")).select(*SHARED))
    key = lambda df: df.sort_values("event_id").reset_index(drop=True)  # noqa: E731
    expected = key(batch_valid[SHARED])
    actual = key(silver)
    expected["transaction_day"] = expected["transaction_day"].astype(str)
    actual["transaction_day"] = actual["transaction_day"].astype(str)
    pd.testing.assert_frame_equal(expected, actual, check_dtype=False)

    silver_rejected = _pandas(spark.read.parquet(str(tmp_path / "r")).select("event_id", "reject_rule"))
    assert dict(zip(batch_rejected["event_id"], batch_rejected["reject_rule"])) == \
        dict(zip(silver_rejected["event_id"], silver_rejected["reject_rule"]))
    assert len(batch_valid) + len(batch_rejected) == len(source)


def test_BAT_03_warehouse_frame_matches_cleaned_transactions_and_silver_total():
    from masterflow.flows.retail_transactions_flow import WAREHOUSE_COLUMNS, to_warehouse_frame

    valid, _ = TransactionsTransformer().split(_dataset())
    frame = to_warehouse_frame(valid)
    assert list(frame.columns) == WAREHOUSE_COLUMNS
    assert (frame["total_amount"] == frame["calculated_total_amount"]).all()
    assert (frame["total_amount"] == valid["total_amount"]).all()  # never the source's total_amount (-1.0)
