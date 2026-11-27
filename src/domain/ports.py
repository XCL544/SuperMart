"""Domain Ports (Interfaces) following Clean Architecture Dependency Inversion Principle."""

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from src.domain.entities import ETLPayload


class DataExtractorPort(ABC):
    """Port for extracting raw tabular/hierarchical records from any file or data stream."""

    @abstractmethod
    def supports(self, path: Path) -> bool:
        """Return True if this extractor supports the given file path or format."""

    @abstractmethod
    def extract(self, path: Path) -> list[dict[str, Any]]:
        """Extract raw records as a list of dictionaries without mutating business meaning."""


class DataLoaderPort(ABC):
    """Port for loading transformed Data Vault 2.0, Quarantine, and Data Mart entities."""

    @abstractmethod
    def load(self, payload: ETLPayload) -> dict[str, Any]:
        """Persist the ETL payload into the target storage system and return load statistics."""
