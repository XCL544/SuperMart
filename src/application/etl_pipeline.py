"""
Application Use Case: Classic Extract -> Transform -> Load (ETL) Pipeline Orchestrator.
Depends only on Domain Ports and coordinates extraction, transformation, loading, and reconciliation.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.domain.entities import ETLPayload
from src.domain.ports import DataLoaderPort
from src.infrastructure.extractors.factory import ExtractorFactory
from src.infrastructure.transformers.supermart_transformer import SuperMartTransformer


@dataclass
class ETLSourceConfig:
    """Paths to input data sources (supports swapping any file to CSV, XLSX, JSON, JSONL, XML, SQLite, Parquet)."""

    clientes_path: Path
    productos_path: Path
    proveedores_path: Path
    tiendas_path: Path
    ventas_path: Path

    @classmethod
    def from_directory(cls, data_dir: str | Path) -> "ETLSourceConfig":
        base = Path(data_dir)
        return cls(
            clientes_path=base / "clientes.json",
            productos_path=base / "productos.xlsx",
            proveedores_path=base / "proveedores.xlsx",
            tiendas_path=base / "tiendas.xlsx",
            ventas_path=base / "ventas.csv",
        )


class SuperMartETLPipeline:
    """
    Classic 3-Stage ETL Pipeline (Extract -> Transform -> Load) built with Clean Architecture.
    """

    def __init__(
        self,
        extractor_factory: ExtractorFactory | None = None,
        transformer: SuperMartTransformer | None = None,
        loaders: list[DataLoaderPort] | None = None,
    ) -> None:
        self.extractor_factory = extractor_factory or ExtractorFactory()
        self.transformer = transformer or SuperMartTransformer()
        self.loaders = loaders or []

    def extract(self, config: ETLSourceConfig) -> dict[str, list[dict[str, Any]]]:
        """Stage 1 (Extract): Read raw records from heterogeneous sources using pluggable extractors."""
        return {
            "clientes": self.extractor_factory.extract(config.clientes_path),
            "productos": self.extractor_factory.extract(config.productos_path),
            "proveedores": self.extractor_factory.extract(config.proveedores_path),
            "tiendas": self.extractor_factory.extract(config.tiendas_path),
            "ventas": self.extractor_factory.extract(config.ventas_path),
        }

    def transform(self, raw_datasets: dict[str, list[dict[str, Any]]]) -> ETLPayload:
        """Stage 2 (Transform): Normalize, classify nulls, enrich, impute attributes, and build Data Vault + Mart."""
        return self.transformer.transform_all(
            raw_clientes=raw_datasets["clientes"],
            raw_productos=raw_datasets["productos"],
            raw_proveedores=raw_datasets["proveedores"],
            raw_tiendas=raw_datasets["tiendas"],
            raw_ventas=raw_datasets["ventas"],
        )

    def load(self, payload: ETLPayload) -> list[dict[str, Any]]:
        """Stage 3 (Load): Persist transformed payload across all configured target loaders."""
        results: list[dict[str, Any]] = []
        for loader in self.loaders:
            results.append(loader.load(payload))
        return results

    def run(self, config: ETLSourceConfig) -> tuple[ETLPayload, list[dict[str, Any]]]:
        """Execute full Extract -> Transform -> Load workflow."""
        raw_datasets = self.extract(config)
        payload = self.transform(raw_datasets)
        load_results = self.load(payload)
        return payload, load_results
