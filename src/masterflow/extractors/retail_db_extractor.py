import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from masterflow.core.extractor import Extractor
from masterflow.connections.postgres import get_retail_engine
from masterflow.config.settings import DatabaseSettings


class RetailDBExtractor(Extractor):
    """
    Concrete extractor that reads data from the retail_raw database.
    """

    def __init__(self, allow_empty: bool = False) -> None:
        """`allow_empty`: an empty source returns an empty frame instead of aborting (scheduled batch ingestion)."""
        self.allow_empty = allow_empty
        self.settings = DatabaseSettings()
        self.engine: Engine = get_retail_engine()

    def extract(self) -> pd.DataFrame:
        query = text(
            f"""
            SELECT *
            FROM {self.settings.retail_schema}.{self.settings.retail_table}
            """
        )

        try:
            with self.engine.connect() as connection:
                df = pd.read_sql(query, connection)
        except Exception as exc:
            raise RuntimeError(
                "Extraction from retail_raw.transactions_raw failed"
            ) from exc

        self._validate_dataframe(df)
        return df

    def _validate_dataframe(self, df: pd.DataFrame) -> None:
        """
        Validate that the extracted DataFrame has the minimum expected structure.
        """

        if df.empty:
            if self.allow_empty:
                return
            raise ValueError("The source table is empty. ETL aborted.")

        expected_columns = {
            "customer_id",
            "product_id",
            "quantity",
            "price",
            "transaction_date",
            "payment_method",
            "store_location",
            "product_category",
            "discount_applied",
            "total_amount",
        }

        missing_columns = expected_columns - set(df.columns)

        if missing_columns:
            raise ValueError(
                f"Expected columns missing from extraction: {missing_columns}"
            )
