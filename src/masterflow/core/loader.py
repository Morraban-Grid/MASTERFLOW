from abc import ABC, abstractmethod

import pandas as pd


class Loader(ABC):
    """Base contract for any data loader."""

    @abstractmethod
    def load(self, data: pd.DataFrame) -> None:
        """Load a DataFrame into the configured destination."""
