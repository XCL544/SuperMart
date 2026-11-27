"""
PostgreSQL Data Vault 2.0 + Business Vault / Data Mart SQL Script Loader & CSV/JSON Reporter.
Generates idempotent PostgreSQL INSERT statements compatible with data_vault.sql.
"""

import csv
import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

from src.domain.entities import ETLPayload
from src.domain.ports import DataLoaderPort


def _sql_literal(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "TRUE" if val else "FALSE"
    if isinstance(val, (int, float)):
        return str(val)
    text = str(val).replace("'", "''")
    return f"'{text}'"


class PostgresSqlScriptLoader(DataLoaderPort):
    """
    Exports:
    1. A complete PostgreSQL SQL script (`postgres_load.sql`) compatible with `data_vault.sql`
       plus the additional tables (`raw_vault.sat_venta_calidad`, `staging.stg_ventas_rechazadas`,
       `datamart.dim_cliente`, `datamart.fact_ventas`).
    2. CSV and JSON analytical & audit artifacts in the output directory.
    """

    def __init__(self, output_dir: str | Path) -> None:
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def load(self, payload: ETLPayload) -> dict[str, Any]:
        sql_path = self.output_dir / "postgres_data_vault_load.sql"
        metrics_path = self.output_dir / "control_metrics_report.json"
        quarantine_csv_path = self.output_dir / "stg_ventas_rechazadas.csv"
        dim_cliente_csv_path = self.output_dir / "dim_cliente.csv"
        fact_ventas_csv_path = self.output_dir / "fact_ventas.csv"

        self._write_postgres_sql(sql_path, payload)
        self._write_json_metrics(metrics_path, payload)
        self._write_csv_exports(
            quarantine_csv_path=quarantine_csv_path,
            dim_cliente_csv_path=dim_cliente_csv_path,
            fact_ventas_csv_path=fact_ventas_csv_path,
            payload=payload,
        )

        return {
            "postgres_sql_script": str(sql_path),
            "control_metrics_json": str(metrics_path),
            "quarantine_csv": str(quarantine_csv_path),
            "dim_cliente_csv": str(dim_cliente_csv_path),
            "fact_ventas_csv": str(fact_ventas_csv_path),
        }

    def _write_postgres_sql(self, sql_path: Path, payload: ETLPayload) -> None:
        lines: list[str] = [
            "-- =============================================================================",
            "-- SUPERMART ETL - POSTGRESQL DATA VAULT 2.0, QUARANTINE & DATA MART LOAD SCRIPT",
            "-- Compatible with data_vault.sql (SHA-256 CHAR(64) Hash Keys & Ghost Records)",
            "-- =============================================================================",
            "BEGIN;",
            "",
            "CREATE SCHEMA IF NOT EXISTS raw_vault;",
            "CREATE SCHEMA IF NOT EXISTS staging;",
            "CREATE SCHEMA IF NOT EXISTS datamart;",
            "",
            "-- Additional Quality Satellite, Quarantine & Dimensional Tables recommended in Ideas para los nulos.docx",
            "CREATE TABLE IF NOT EXISTS raw_vault.sat_venta_calidad (",
            "    link_venta_hk         CHAR(64)     NOT NULL REFERENCES raw_vault.link_venta(link_venta_hk),",
            "    load_date             TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,",
            "    hash_diff             CHAR(64)     NOT NULL,",
            "    client_status         VARCHAR(30)  NOT NULL,",
            "    null_reason           VARCHAR(40)  NOT NULL,",
            "    raw_customer_id       VARCHAR(50),",
            "    anon_client_id        VARCHAR(50),",
            "    is_imputed            SMALLINT     NOT NULL DEFAULT 0,",
            "    imputation_method     VARCHAR(50)  NOT NULL DEFAULT 'NONE',",
            "    imputation_confidence NUMERIC(5,4) NOT NULL DEFAULT 1.0000,",
            "    anomaly_notes         VARCHAR(250),",
            "    record_source         VARCHAR(100) NOT NULL,",
            "    PRIMARY KEY (link_venta_hk, load_date)",
            ");",
            "",
            "CREATE TABLE IF NOT EXISTS staging.stg_ventas_rechazadas (",
            "    quarantine_id    SERIAL       PRIMARY KEY,",
            "    raw_row          JSONB        NOT NULL,",
            "    error_code       VARCHAR(40)  NOT NULL,",
            "    error_detail     VARCHAR(250),",
            "    source_system    VARCHAR(100) NOT NULL,",
            "    load_timestamp   TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,",
            "    reprocessed_flag BOOLEAN      NOT NULL DEFAULT FALSE",
            ");",
            "",
            "CREATE TABLE IF NOT EXISTS datamart.dim_cliente (",
            "    client_sk             INTEGER      PRIMARY KEY,",
            "    client_id             VARCHAR(50)  NOT NULL UNIQUE,",
            "    hub_cliente_hk        CHAR(64)     NOT NULL,",
            "    nombre                VARCHAR(150) NOT NULL,",
            "    email                 VARCHAR(150),",
            "    fecha_nacimiento      DATE,",
            "    region                VARCHAR(50)  NOT NULL,",
            "    fecha_registro        DATE,",
            "    preferencia_principal VARCHAR(50)  NOT NULL,",
            "    is_imputed_pref       SMALLINT     NOT NULL DEFAULT 0,",
            "    imputation_method     VARCHAR(50)  NOT NULL DEFAULT 'NONE',",
            "    imputation_confidence NUMERIC(5,4) NOT NULL DEFAULT 1.0000,",
            "    tipo_miembro          VARCHAR(50)  NOT NULL",
            ");",
            "",
            "CREATE TABLE IF NOT EXISTS datamart.fact_ventas (",
            "    order_id           VARCHAR(50)    PRIMARY KEY,",
            "    client_sk          INTEGER        NOT NULL REFERENCES datamart.dim_cliente(client_sk),",
            "    product_id         VARCHAR(50)    NOT NULL,",
            "    tienda_id          VARCHAR(50)    NOT NULL,",
            "    fecha_venta        DATE           NOT NULL,",
            "    cantidad           INTEGER        NOT NULL,",
            "    precio_unitario    NUMERIC(12, 2) NOT NULL,",
            "    descuento          NUMERIC(5, 4)  NOT NULL,",
            "    importe_bruto      NUMERIC(14, 2) NOT NULL,",
            "    importe_neto       NUMERIC(14, 2) NOT NULL,",
            "    client_status      VARCHAR(30)    NOT NULL,",
            "    null_reason        VARCHAR(40)    NOT NULL,",
            "    anon_client_id     VARCHAR(50),",
            "    had_metric_anomaly SMALLINT       NOT NULL DEFAULT 0",
            ");",
            "",
            "-- 1. HUBS (Including Ghost Records with Zero/Sentinel Keys)",
        ]

        for h in payload.hub_clientes:
            lines.append(
                f"INSERT INTO raw_vault.hub_cliente (hub_cliente_hk, customer_id, load_date, record_source) "
                f"VALUES ({_sql_literal(h.hub_cliente_hk)}, {_sql_literal(h.customer_id)}, {_sql_literal(h.load_date.isoformat())}, {_sql_literal(h.record_source)}) "
                f"ON CONFLICT (customer_id) DO NOTHING;"
            )
        for h in payload.hub_productos:
            lines.append(
                f"INSERT INTO raw_vault.hub_producto (hub_producto_hk, product_id, load_date, record_source) "
                f"VALUES ({_sql_literal(h.hub_producto_hk)}, {_sql_literal(h.product_id)}, {_sql_literal(h.load_date.isoformat())}, {_sql_literal(h.record_source)}) "
                f"ON CONFLICT (product_id) DO NOTHING;"
            )
        for h in payload.hub_proveedores:
            lines.append(
                f"INSERT INTO raw_vault.hub_proveedor (hub_proveedor_hk, proveedor_id, load_date, record_source) "
                f"VALUES ({_sql_literal(h.hub_proveedor_hk)}, {_sql_literal(h.proveedor_id)}, {_sql_literal(h.load_date.isoformat())}, {_sql_literal(h.record_source)}) "
                f"ON CONFLICT (proveedor_id) DO NOTHING;"
            )
        for h in payload.hub_tiendas:
            lines.append(
                f"INSERT INTO raw_vault.hub_tienda (hub_tienda_hk, tienda_id, load_date, record_source) "
                f"VALUES ({_sql_literal(h.hub_tienda_hk)}, {_sql_literal(h.tienda_id)}, {_sql_literal(h.load_date.isoformat())}, {_sql_literal(h.record_source)}) "
                f"ON CONFLICT (tienda_id) DO NOTHING;"
            )
        for h in payload.hub_ordenes:
            lines.append(
                f"INSERT INTO raw_vault.hub_orden (hub_orden_hk, order_id, load_date, record_source) "
                f"VALUES ({_sql_literal(h.hub_orden_hk)}, {_sql_literal(h.order_id)}, {_sql_literal(h.load_date.isoformat())}, {_sql_literal(h.record_source)}) "
                f"ON CONFLICT (order_id) DO NOTHING;"
            )

        lines.append("\n-- 2. LINKS")
        for l in payload.link_producto_proveedor:
            lines.append(
                f"INSERT INTO raw_vault.link_producto_proveedor (link_prod_prov_hk, hub_producto_hk, hub_proveedor_hk, load_date, record_source) "
                f"VALUES ({_sql_literal(l.link_prod_prov_hk)}, {_sql_literal(l.hub_producto_hk)}, {_sql_literal(l.hub_proveedor_hk)}, {_sql_literal(l.load_date.isoformat())}, {_sql_literal(l.record_source)}) "
                f"ON CONFLICT (link_prod_prov_hk) DO NOTHING;"
            )
        for l in payload.link_ventas:
            lines.append(
                f"INSERT INTO raw_vault.link_venta (link_venta_hk, hub_orden_hk, hub_cliente_hk, hub_producto_hk, hub_tienda_hk, load_date, record_source) "
                f"VALUES ({_sql_literal(l.link_venta_hk)}, {_sql_literal(l.hub_orden_hk)}, {_sql_literal(l.hub_cliente_hk)}, {_sql_literal(l.hub_producto_hk)}, {_sql_literal(l.hub_tienda_hk)}, {_sql_literal(l.load_date.isoformat())}, {_sql_literal(l.record_source)}) "
                f"ON CONFLICT (link_venta_hk) DO NOTHING;"
            )

        lines.append("\n-- 3. SATELLITES")
        for s in payload.sat_cliente_detalle:
            lines.append(
                f"INSERT INTO raw_vault.sat_cliente_detalle (hub_cliente_hk, load_date, hash_diff, nombre, email, fecha_nacimiento, region, fecha_registro, record_source) "
                f"VALUES ({_sql_literal(s.hub_cliente_hk)}, {_sql_literal(s.load_date.isoformat())}, {_sql_literal(s.hash_diff)}, {_sql_literal(s.nombre)}, {_sql_literal(s.email)}, {_sql_literal(s.fecha_nacimiento.isoformat() if s.fecha_nacimiento else None)}, {_sql_literal(s.region)}, {_sql_literal(s.fecha_registro.isoformat() if s.fecha_registro else None)}, {_sql_literal(s.record_source)}) "
                f"ON CONFLICT (hub_cliente_hk, load_date) DO NOTHING;"
            )
        for s in payload.sat_cliente_preferencias:
            lines.append(
                f"INSERT INTO raw_vault.sat_cliente_preferencias (hub_cliente_hk, load_date, preferencia, hash_diff, record_source) "
                f"VALUES ({_sql_literal(s.hub_cliente_hk)}, {_sql_literal(s.load_date.isoformat())}, {_sql_literal(s.preferencia)}, {_sql_literal(s.hash_diff)}, {_sql_literal(s.record_source)}) "
                f"ON CONFLICT (hub_cliente_hk, load_date, preferencia) DO NOTHING;"
            )
        for s in payload.sat_producto_detalle:
            lines.append(
                f"INSERT INTO raw_vault.sat_producto_detalle (hub_producto_hk, load_date, hash_diff, nombre_producto, categoria, precio_base, stock_minimo, record_source) "
                f"VALUES ({_sql_literal(s.hub_producto_hk)}, {_sql_literal(s.load_date.isoformat())}, {_sql_literal(s.hash_diff)}, {_sql_literal(s.nombre_producto)}, {_sql_literal(s.categoria)}, {_sql_literal(str(s.precio_base) if s.precio_base is not None else None)}, {_sql_literal(s.stock_minimo)}, {_sql_literal(s.record_source)}) "
                f"ON CONFLICT (hub_producto_hk, load_date) DO NOTHING;"
            )
        for s in payload.sat_proveedor_detalle:
            lines.append(
                f"INSERT INTO raw_vault.sat_proveedor_detalle (hub_proveedor_hk, load_date, hash_diff, nombre_proveedor, pais, fecha_contrato, record_source) "
                f"VALUES ({_sql_literal(s.hub_proveedor_hk)}, {_sql_literal(s.load_date.isoformat())}, {_sql_literal(s.hash_diff)}, {_sql_literal(s.nombre_proveedor)}, {_sql_literal(s.pais)}, {_sql_literal(s.fecha_contrato.isoformat() if s.fecha_contrato else None)}, {_sql_literal(s.record_source)}) "
                f"ON CONFLICT (hub_proveedor_hk, load_date) DO NOTHING;"
            )
        for s in payload.sat_tienda_detalle:
            lines.append(
                f"INSERT INTO raw_vault.sat_tienda_detalle (hub_tienda_hk, load_date, hash_diff, nombre_tienda, region, direccion, record_source) "
                f"VALUES ({_sql_literal(s.hub_tienda_hk)}, {_sql_literal(s.load_date.isoformat())}, {_sql_literal(s.hash_diff)}, {_sql_literal(s.nombre_tienda)}, {_sql_literal(s.region)}, {_sql_literal(s.direccion)}, {_sql_literal(s.record_source)}) "
                f"ON CONFLICT (hub_tienda_hk, load_date) DO NOTHING;"
            )
        for s in payload.sat_venta_detalle:
            lines.append(
                f"INSERT INTO raw_vault.sat_venta_detalle (link_venta_hk, load_date, hash_diff, fecha_venta, cantidad, precio_unitario, descuento, record_source) "
                f"VALUES ({_sql_literal(s.link_venta_hk)}, {_sql_literal(s.load_date.isoformat())}, {_sql_literal(s.hash_diff)}, {_sql_literal(s.fecha_venta.isoformat() if s.fecha_venta else None)}, {_sql_literal(s.cantidad)}, {_sql_literal(str(s.precio_unitario) if s.precio_unitario is not None else None)}, {_sql_literal(str(s.descuento) if s.descuento is not None else None)}, {_sql_literal(s.record_source)}) "
                f"ON CONFLICT (link_venta_hk, load_date) DO NOTHING;"
            )
        for s in payload.sat_venta_calidad:
            lines.append(
                f"INSERT INTO raw_vault.sat_venta_calidad (link_venta_hk, load_date, hash_diff, client_status, null_reason, raw_customer_id, anon_client_id, is_imputed, imputation_method, imputation_confidence, anomaly_notes, record_source) "
                f"VALUES ({_sql_literal(s.link_venta_hk)}, {_sql_literal(s.load_date.isoformat())}, {_sql_literal(s.hash_diff)}, {_sql_literal(s.client_status.value)}, {_sql_literal(s.null_reason.value)}, {_sql_literal(s.raw_customer_id)}, {_sql_literal(s.anon_client_id)}, {s.is_imputed}, {_sql_literal(s.imputation_method)}, {s.imputation_confidence}, {_sql_literal(s.anomaly_notes)}, {_sql_literal(s.record_source)}) "
                f"ON CONFLICT (link_venta_hk, load_date) DO NOTHING;"
            )

        lines.append("\nCOMMIT;")
        sql_path.write_text("\n".join(lines), encoding="utf-8")

    def _write_json_metrics(self, metrics_path: Path, payload: ETLPayload) -> None:
        metrics_path.write_text(
            json.dumps(payload.control_metrics, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )

    def _write_csv_exports(
        self,
        quarantine_csv_path: Path,
        dim_cliente_csv_path: Path,
        fact_ventas_csv_path: Path,
        payload: ETLPayload,
    ) -> None:
        with open(quarantine_csv_path, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["error_code", "error_detail", "source_system", "load_timestamp", "reprocessed_flag", "raw_row"])
            for q in payload.quarantine_records:
                writer.writerow(
                    [
                        q.error_code.value,
                        q.error_detail,
                        q.source_system,
                        q.load_timestamp.isoformat(),
                        q.reprocessed_flag,
                        json.dumps(q.raw_row, ensure_ascii=False),
                    ]
                )

        if payload.dim_clientes:
            with open(dim_cliente_csv_path, "w", encoding="utf-8", newline="") as f:
                fieldnames = list(asdict(payload.dim_clientes[0]).keys())
                dict_writer = csv.DictWriter(f, fieldnames=fieldnames)
                dict_writer.writeheader()
                for d in payload.dim_clientes:
                    dict_writer.writerow(asdict(d))

        if payload.fact_ventas:
            with open(fact_ventas_csv_path, "w", encoding="utf-8", newline="") as f:
                fieldnames = list(asdict(payload.fact_ventas[0]).keys())
                dict_writer = csv.DictWriter(f, fieldnames=fieldnames)
                dict_writer.writeheader()
                for fv in payload.fact_ventas:
                    dict_writer.writerow(asdict(fv))
