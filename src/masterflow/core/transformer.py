from abc import ABC, abstractmethod

import pandas as pd


class Transformer(ABC):
    """Base contract for any data transformation."""

    @abstractmethod
    def transform(self, data: pd.DataFrame) -> pd.DataFrame:
        """Apply a transformation to a DataFrame and return the result."""
