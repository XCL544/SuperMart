"""
Main CLI entrypoint for the SuperMart Clean Architecture ETL Pipeline.
Executes Extraction (JSON, Excel .xlsx, CSV + extensible XML/SQLite/Parquet),
Transformation (Null Handling Variants A-G, SHA-256 Hash Keys, Ghost Records, Sentinel SKs),
and Loading (SQLite Warehouse, PostgreSQL Data Vault Script, and CSV/JSON Control Reports).
"""

import argparse
import json
from pathlib import Path

from src.application.etl_pipeline import ETLSourceConfig, SuperMartETLPipeline
from src.infrastructure.loaders.postgres_sql_loader import PostgresSqlScriptLoader
from src.infrastructure.loaders.sqlite_loader import SqliteWarehouseLoader


def main() -> None:
    parser = argparse.ArgumentParser(description="SuperMart Modular ETL (Data Vault 2.0 + Data Mart + Null Governance)")
    parser.add_argument(
        "--source-dir",
        type=str,
        default="data",
        help="Directory containing input files (clientes.json, productos.xlsx, proveedores.xlsx, tiendas.xlsx, ventas.csv)",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default="output",
        help="Directory for SQLite database, PostgreSQL load script, quarantine CSV, and control metrics",
    )
    args = parser.parse_args()

    base_dir = Path(__file__).resolve().parent
    source_dir = (base_dir / args.source_dir).resolve() if not Path(args.source_dir).is_absolute() else Path(args.source_dir)
    output_dir = (base_dir / args.output_dir).resolve() if not Path(args.output_dir).is_absolute() else Path(args.output_dir)

    config = ETLSourceConfig.from_directory(source_dir)
    sqlite_loader = SqliteWarehouseLoader(output_dir / "supermart_warehouse.db")
    postgres_loader = PostgresSqlScriptLoader(output_dir)

    pipeline = SuperMartETLPipeline(loaders=[sqlite_loader, postgres_loader])
    payload, load_results = pipeline.run(config)

    print("=" * 80)
    print("SUPERMART ETL PIPELINE COMPLETED SUCCESSFULLY")
    print("=" * 80)
    print("\n1. CONTROL & NULL GOVERNANCE METRICS (Section 5 of Specification):")
    print(json.dumps(payload.control_metrics, indent=2, ensure_ascii=False))
    print("\n2. TARGET LOAD RESULTS:")
    print(json.dumps(load_results, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
