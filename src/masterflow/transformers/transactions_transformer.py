import pandas as pd
import numpy as np

from masterflow.core.transformer import Transformer

class TransactionsTransformer(Transformer):
    """Cleans, types and applies business rules to retail transaction data."""

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        """Run every transformation step over the transactions DataFrame."""

        df = df.copy()

        df = self._normalize_column_names(df)
        df = self._convert_data_types(df)
        df = self._apply_business_rules(df)
        df = self._remove_invalid_records(df)

        return df
    
    @staticmethod
    def _normalize_column_names(df: pd.DataFrame) -> pd.DataFrame:
        # Normalize column names: lowercase, snake_case, no special characters

        df.columns = (
            df.columns
            .str.strip()
            .str.lower()
            .str.replace(" ", "_")
            .str.replace(r"[^\w_]", "", regex=True)
        ) 

        return df

    @staticmethod
    def _convert_data_types(df: pd.DataFrame) -> pd.DataFrame:
        # Cast columns to their proper data types
        if "transaction_date" in df.columns:
            df["transaction_date"] = pd.to_datetime(
                df["transaction_date"],
                errors="coerce"
            )

        numeric_columns = [
            "quantity",
            "price",
            "discount_applied",
            "total_amount",
        ]

        for column in numeric_columns:
            if column in df.columns:
                df[column] = pd.to_numeric(df[column], errors="coerce")

        return df
    
    @staticmethod
    def _apply_business_rules(df: pd.DataFrame) -> pd.DataFrame:
        # Apply the business rules defined for retail transactions.

        # Rule 1: the discount must be between 0 and 100
        if "discount_applied" in df.columns:
            invalid_discount_mask = (
                (df["discount_applied"] < 0) |
                (df["discount_applied"] > 100)
            )

            df.loc[invalid_discount_mask, "discount_applied"] = np.nan

        # Rule 2: recompute the total amount (only if the required columns exist)
        required_columns = {"quantity", "price", "discount_applied"}
        if required_columns.issubset(df.columns):
            df["calculated_total_amount"] = (
                df["quantity"] * df["price"]
            ) * (1 - df["discount_applied"] / 100)

        return df
    
    @staticmethod
    def _remove_invalid_records(df: pd.DataFrame) -> pd.DataFrame:
        # Drop records that do not meet the minimum quality criteria

        required_for_dropna = [
            col for col in [
                "customer_id",
                "product_id",
                "transaction_date",
                "quantity",
                "price",
                "calculated_total_amount",
            ]
            if col in df.columns
        ]

        if required_for_dropna:
            df = df.dropna(subset=required_for_dropna)

        if "quantity" in df.columns:
            df = df[df["quantity"] > 0]

        if "price" in df.columns:
            df = df[df["price"] > 0]

        return df
