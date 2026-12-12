import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from masterflow.config.settings import DatabaseSettings
from masterflow.connections.postgres import get_masterflow_engine
from masterflow.core.loader import Loader


class MasterflowDBLoader(Loader):
    """Loads clean data into the target database (masterflow_db)."""

    def __init__(self, mode: str = "truncate_insert") -> None:
        self.engine: Engine = get_masterflow_engine()
        self.settings = DatabaseSettings()
        self.mode = mode

    def load(self, df: pd.DataFrame) -> None:
        """Load the DataFrame into the target table using the configured mode."""
        if df.empty:
            raise ValueError("The DataFrame is empty. There is no data to load.")

        if self.mode == "replace":
            self._write(df, if_exists="replace")
        elif self.mode == "append":
            self._write(df, if_exists="append")
        elif self.mode == "truncate_insert":
            self._truncate_and_insert(df)
        else:
            raise ValueError(f"Unsupported load mode: {self.mode}")

    def _truncate_and_insert(self, df: pd.DataFrame) -> None:
        """Truncate the target table and insert the data in a single transaction.

        Re-running the load always yields the same final state (idempotent).
        """
        table_name = f"{self.settings.masterflow_schema}.{self.settings.masterflow_table}"

        with self.engine.begin() as connection:
            connection.execute(text(f"TRUNCATE TABLE {table_name}"))
            df.to_sql(
                name=self.settings.masterflow_table,
                schema=self.settings.masterflow_schema,
                con=connection,
                if_exists="append",
                index=False,
                method="multi",
            )

    def _write(self, df: pd.DataFrame, if_exists: str) -> None:
        df.to_sql(
            name=self.settings.masterflow_table,
            schema=self.settings.masterflow_schema,
            con=self.engine,
            if_exists=if_exists,
            index=False,
            method="multi",
        )
