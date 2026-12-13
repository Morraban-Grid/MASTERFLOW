"""Prefect flow: the batch "warehouse path" retail_raw -> masterflow_db.cleaned_transactions (spec 008).

It applies the same rules as Silver (BAT-02) and its output equals Silver for the same input (BAT-03,
`tests/test_batch_parity.py`). The Medallion path for the same data is `masterflow.spark.jobs batch`.
"""
import pandas as pd
from prefect import flow, task

from masterflow.connections.postgres import get_masterflow_engine
from masterflow.extractors.retail_db_extractor import RetailDBExtractor
from masterflow.loaders.masterflow_db_loader import MasterflowDBLoader
from masterflow.metadata.lineage import lineage_for
from masterflow.metadata.store import PostgresMetadataStore
from masterflow.transformers.transactions_transformer import TransactionsTransformer
from masterflow.utils.logging import bind_log_context, get_logger

logger = get_logger(__name__)

WAREHOUSE_LAYER = "warehouse"
WAREHOUSE_COLUMNS = ["customer_id", "product_id", "quantity", "price", "transaction_date", "payment_method",
                     "store_location", "product_category", "discount_applied", "total_amount",
                     "calculated_total_amount"]


def to_warehouse_frame(valid: pd.DataFrame) -> pd.DataFrame:
    """Shape valid rows like `cleaned_transactions`; `total_amount` is the recomputed one (SLV-R5)."""
    return valid.assign(calculated_total_amount=valid["total_amount"])[WAREHOUSE_COLUMNS]


@task(retries=2, retry_delay_seconds=10)
def extract():
    df = RetailDBExtractor().extract()
    logger.info("[EXTRACT] Rows extracted: %d", len(df))
    return df


@task
def transform(df):
    valid, rejected = TransactionsTransformer().split(df)
    logger.info("[TRANSFORM] valid=%d rejected=%d", len(valid), len(rejected))
    return valid, len(rejected)


@task(retries=2, retry_delay_seconds=10)
def load(df) -> None:
    MasterflowDBLoader(mode="truncate_insert").load(to_warehouse_frame(df))
    logger.info("[LOAD] Data loaded successfully into masterflow_db")


@flow(name="retail-transactions-etl")
def run_retail_transactions_etl() -> None:
    store = PostgresMetadataStore(get_masterflow_engine())
    run_id = store.start_run(WAREHOUSE_LAYER)  # BAT-04: tracked like any other layer
    unbind_log_context = bind_log_context(run_id=run_id, layer=WAREHOUSE_LAYER)
    try:
        raw = extract()
        valid, rejected = transform(raw)
        load(valid)
        store.complete_layer_run(run_id, len(raw), len(valid), rejected, 0, watermark=None,
                                 lineage=lineage_for(WAREHOUSE_LAYER))
    except Exception:
        store.fail_run(run_id)
        raise
    finally:
        unbind_log_context()


if __name__ == "__main__":
    run_retail_transactions_etl()
