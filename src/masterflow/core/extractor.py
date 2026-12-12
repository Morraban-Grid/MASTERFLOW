from abc import ABC, abstractmethod

import pandas as pd


class Extractor(ABC):
    """Base contract for any data extractor."""

    @abstractmethod
    def extract(self) -> pd.DataFrame:
        """Extract data from a source and return it as a pandas DataFrame."""
