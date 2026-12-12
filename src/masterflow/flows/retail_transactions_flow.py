"""Prefect flow: batch ETL from retail_raw to masterflow_db."""
from prefect import flow, task

from masterflow.extractors.retail_db_extractor import RetailDBExtractor
from masterflow.loaders.masterflow_db_loader import MasterflowDBLoader
from masterflow.transformers.transactions_transformer import TransactionsTransformer
from masterflow.utils.logging import get_logger

logger = get_logger(__name__)


@task(retries=2, retry_delay_seconds=10)
def extract():
    df = RetailDBExtractor().extract()
    logger.info("[EXTRACT] Rows extracted: %d", len(df))
    return df


@task
def transform(df):
    result = TransactionsTransformer().transform(df)
    logger.info("[TRANSFORM] Rows after transform: %d", len(result))
    return result


@task(retries=2, retry_delay_seconds=10)
def load(df) -> None:
    MasterflowDBLoader(mode="truncate_insert").load(df)
    logger.info("[LOAD] Data loaded successfully into masterflow_db")


@flow(name="retail-transactions-etl")
def run_retail_transactions_etl() -> None:
    load(transform(extract()))


if __name__ == "__main__":
    run_retail_transactions_etl()
