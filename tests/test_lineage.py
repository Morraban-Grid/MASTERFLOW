"""MET-03: lineage edges recorded for every layer run (pure definitions)."""
import pytest

from masterflow.metadata.lineage import Dataset, lineage_for


def _names(edges):
    return [(src.name, tgt.name) for src, tgt in edges]


def test_MET_03_bronze_reads_the_kafka_topic():
    edges = lineage_for("bronze")
    assert _names(edges) == [("kafka.retail.transactions", "bronze.transactions")]
    assert edges[0][0].layer == "source" and edges[0][1].layer == "bronze"


def test_MET_03_silver_reads_bronze():
    assert _names(lineage_for("silver")) == [("bronze.transactions", "silver.transactions")]


def test_MET_03_gold_feeds_both_datasets_and_their_warehouse_tables():
    assert sorted(_names(lineage_for("gold"))) == sorted([
        ("silver.transactions", "gold.daily_sales"),
        ("silver.transactions", "gold.customer_summary"),
        ("gold.daily_sales", "warehouse.gold.daily_sales"),
        ("gold.customer_summary", "warehouse.gold.customer_summary"),
    ])


def test_MET_03_datasets_carry_layer_and_location():
    silver = lineage_for("silver")[0][1]
    assert isinstance(silver, Dataset)
    assert silver.layer == "silver" and silver.location.startswith("s3a://silver/")
    warehouse = [t for _, t in lineage_for("gold") if t.layer == "warehouse"]
    assert {w.location for w in warehouse} == {"postgresql://masterflow_db/gold.daily_sales",
                                               "postgresql://masterflow_db/gold.customer_summary"}


def test_MET_03_unknown_layer_is_rejected():
    with pytest.raises(ValueError):
        lineage_for("platinum")
