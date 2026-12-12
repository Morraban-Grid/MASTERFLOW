from masterflow.core.extractor import Extractor
from masterflow.core.loader import Loader
from masterflow.core.transformer import Transformer


class Pipeline:
    """Runs extract -> transform -> load without knowing the concrete implementations."""

    def __init__(self, extractor: Extractor, transformer: Transformer, loader: Loader) -> None:
        self.extractor = extractor
        self.transformer = transformer
        self.loader = loader

    def run(self) -> None:
        raw_data = self.extractor.extract()
        transformed_data = self.transformer.transform(raw_data)
        self.loader.load(transformed_data)
