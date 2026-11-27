"""Factory and Registry for pluggable multi-format Data Extractors."""

from pathlib import Path
from typing import Any

from src.domain.ports import DataExtractorPort
from src.infrastructure.extractors.file_extractors import (
    CsvExtractor,
    ExcelXlsxExtractor,
    JsonExtractor,
    ParquetExtractor,
    SqliteExtractor,
    XmlExtractor,
)


class ExtractorFactory:
    """
    Open/Closed Principle (OCP) Factory: pre-registers standard and future extractors
    (CSV, TSV, JSON, JSONL, Excel .xlsx, XML, SQLite, Parquet) and allows registering custom ones at runtime.
    """

    def __init__(self) -> None:
        self._extractors: list[DataExtractorPort] = [
            CsvExtractor(),
            JsonExtractor(),
            ExcelXlsxExtractor(),
            XmlExtractor(),
            SqliteExtractor(),
            ParquetExtractor(),
        ]

    def register(self, extractor: DataExtractorPort) -> None:
        """Register a new format extractor dynamically without modifying existing code."""
        self._extractors.insert(0, extractor)

    def get_extractor(self, path: Path) -> DataExtractorPort:
        """Resolve the appropriate extractor for the given file path."""
        for extractor in self._extractors:
            if extractor.supports(path):
                return extractor
        supported = ", ".join(
            sorted(
                ext
                for e in self._extractors
                for ext in getattr(e, "SUPPORTED_SUFFIXES", set())
            )
        )
        raise ValueError(f"No extractor registered for file '{path}'. Supported extensions: {supported}")

    def extract(self, path: str | Path) -> list[dict[str, Any]]:
        """Convenience method to resolve extractor and extract records in one call."""
        target = Path(path)
        extractor = self.get_extractor(target)
        return extractor.extract(target)
