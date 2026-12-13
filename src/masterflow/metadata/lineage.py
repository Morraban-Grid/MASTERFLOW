"""Lineage definitions: which dataset each Medallion layer reads and writes (MET-03)."""
from dataclasses import dataclass

from masterflow.config.settings import DatabaseSettings, KafkaSettings, LakeSettings

DATASET = "transactions"
GOLD_DATASETS = ("daily_sales", "customer_summary")


@dataclass(frozen=True)
class Dataset:
    """A node of the lineage graph (matches a row of metadata.datasets)."""

    name: str
    layer: str  # source | bronze | silver | gold | warehouse
    location: str


Edge = tuple[Dataset, Dataset]  # (source, target)


def lineage_for(layer: str) -> list[Edge]:
    """Return the (source, target) dataset edges recorded by a run of `layer`."""
    lake, kafka, db = LakeSettings(), KafkaSettings(), DatabaseSettings()

    topic = Dataset(f"kafka.{kafka.topic}", "source", f"kafka://{kafka.topic}")
    bronze = Dataset(f"bronze.{DATASET}", "bronze", lake.path("bronze", DATASET))
    silver = Dataset(f"silver.{DATASET}", "silver", lake.path("silver", DATASET))

    if layer == "batch":
        retail = Dataset(f"postgres.{db.retail_db_name}.{db.retail_table}", "source",
                         f"postgresql://{db.retail_db_name}/{db.retail_schema}.{db.retail_table}")
        return [(retail, bronze)]
    if layer == "warehouse":
        retail = Dataset(f"postgres.{db.retail_db_name}.{db.retail_table}", "source",
                         f"postgresql://{db.retail_db_name}/{db.retail_schema}.{db.retail_table}")
        cleaned = Dataset(f"warehouse.{db.masterflow_table}", "warehouse",
                          f"postgresql://{db.masterflow_db_name}/{db.masterflow_schema}.{db.masterflow_table}")
        return [(retail, cleaned)]
    if layer == "bronze":
        return [(topic, bronze)]
    if layer == "silver":
        return [(bronze, silver)]
    if layer == "gold":
        edges: list[Edge] = []
        for name in GOLD_DATASETS:
            gold = Dataset(f"gold.{name}", "gold", lake.path("gold", name))
            table = Dataset(f"warehouse.gold.{name}", "warehouse", f"postgresql://{db.masterflow_db_name}/gold.{name}")
            edges += [(silver, gold), (gold, table)]
        return edges
    raise ValueError(f"Unknown Medallion layer: {layer}")
