import pandas as pd

from masterflow.core.transformer import Transformer
from masterflow.rules import pandas_rules


class TransactionsTransformer(Transformer):
    """Batch transformer: applies exactly the Silver business rules of spec 003 (BAT-02).

    Records that break a rule are rejected (never corrected), like in Silver.
    """

    def split(self, df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Return (valid, rejected); rejected rows keep the original data plus `reject_rule`."""
        prepared = pandas_rules.add_event_ids(pandas_rules.convert_types(pandas_rules.normalize_columns(df)))
        return pandas_rules.split_valid_rejected(prepared)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        """Return only the valid rows, with `total_amount` recomputed and `transaction_day`."""
        valid, _ = self.split(df)
        return valid
