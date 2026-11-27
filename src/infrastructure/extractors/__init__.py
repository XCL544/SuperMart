"""Multi-format Extractors package (CSV, TSV, JSON, JSONL, XLSX, XML, SQLite, Parquet)."""

from src.infrastructure.extractors.factory import ExtractorFactory

__all__ = ["ExtractorFactory"]
