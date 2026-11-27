"""
SQLite Relational Data Warehouse Loader (Data Vault 2.0 + Quarantine + Dimensional Data Mart).
Also supports Late-Arriving Customer Reconciliation (Variant D).
"""

import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.domain.entities import ETLPayload
from src.domain.enums import ClientStatus, NullReason
from src.domain.ports import DataLoaderPort
from src.domain.value_objects import compute_client_hash_key, compute_sha256_hex


class SqliteWarehouseLoader(DataLoaderPort):
    """
    Persists the full Data Vault 2.0 model (Hubs, Links, Satellites, Sat_Venta_Calidad),
    Staging Quarantine (stg_ventas_rechazadas), and Dimensional Data Mart (Dim_Cliente, Fact_Ventas)
    into a ready-to-query local SQLite database.
    """

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

    def _init_schema(self, conn: sqlite3.Connection) -> None:
        conn.executescript(
            """
            PRAGMA foreign_keys = ON;

            -- 1. HUBS
            CREATE TABLE IF NOT EXISTS hub_cliente (
                hub_cliente_hk  TEXT PRIMARY KEY,
                customer_id     TEXT NOT NULL UNIQUE,
                load_date       TEXT NOT NULL,
                record_source   TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS hub_producto (
                hub_producto_hk TEXT PRIMARY KEY,
                product_id      TEXT NOT NULL UNIQUE,
                load_date       TEXT NOT NULL,
                record_source   TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS hub_proveedor (
                hub_proveedor_hk TEXT PRIMARY KEY,
                proveedor_id     TEXT NOT NULL UNIQUE,
                load_date        TEXT NOT NULL,
                record_source    TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS hub_tienda (
                hub_tienda_hk   TEXT PRIMARY KEY,
                tienda_id       TEXT NOT NULL UNIQUE,
                load_date       TEXT NOT NULL,
                record_source   TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS hub_orden (
                hub_orden_hk    TEXT PRIMARY KEY,
                order_id        TEXT NOT NULL UNIQUE,
                load_date       TEXT NOT NULL,
                record_source   TEXT NOT NULL
            );

            -- 2. LINKS
            CREATE TABLE IF NOT EXISTS link_producto_proveedor (
                link_prod_prov_hk TEXT PRIMARY KEY,
                hub_producto_hk   TEXT NOT NULL REFERENCES hub_producto(hub_producto_hk),
                hub_proveedor_hk  TEXT NOT NULL REFERENCES hub_proveedor(hub_proveedor_hk),
                load_date         TEXT NOT NULL,
                record_source     TEXT NOT NULL,
                UNIQUE (hub_producto_hk, hub_proveedor_hk)
            );

            CREATE TABLE IF NOT EXISTS link_venta (
                link_venta_hk   TEXT PRIMARY KEY,
                hub_orden_hk    TEXT NOT NULL REFERENCES hub_orden(hub_orden_hk),
                hub_cliente_hk  TEXT NOT NULL REFERENCES hub_cliente(hub_cliente_hk),
                hub_producto_hk TEXT NOT NULL REFERENCES hub_producto(hub_producto_hk),
                hub_tienda_hk   TEXT NOT NULL REFERENCES hub_tienda(hub_tienda_hk),
                load_date       TEXT NOT NULL,
                record_source   TEXT NOT NULL,
                UNIQUE (hub_orden_hk, hub_cliente_hk, hub_producto_hk, hub_tienda_hk)
            );

            -- 3. SATELLITES
            CREATE TABLE IF NOT EXISTS sat_cliente_detalle (
                hub_cliente_hk   TEXT NOT NULL REFERENCES hub_cliente(hub_cliente_hk),
                load_date        TEXT NOT NULL,
                hash_diff        TEXT NOT NULL,
                nombre           TEXT,
                email            TEXT,
                fecha_nacimiento TEXT,
                region           TEXT,
                fecha_registro   TEXT,
                record_source    TEXT NOT NULL,
                PRIMARY KEY (hub_cliente_hk, load_date)
            );

            CREATE TABLE IF NOT EXISTS sat_cliente_preferencias (
                hub_cliente_hk   TEXT NOT NULL REFERENCES hub_cliente(hub_cliente_hk),
                load_date        TEXT NOT NULL,
                preferencia      TEXT NOT NULL,
                hash_diff        TEXT NOT NULL,
                record_source    TEXT NOT NULL,
                PRIMARY KEY (hub_cliente_hk, load_date, preferencia)
            );

            CREATE TABLE IF NOT EXISTS sat_producto_detalle (
                hub_producto_hk  TEXT NOT NULL REFERENCES hub_producto(hub_producto_hk),
                load_date        TEXT NOT NULL,
                hash_diff        TEXT NOT NULL,
                nombre_producto  TEXT,
                categoria        TEXT,
                precio_base      NUMERIC,
                stock_minimo     INTEGER,
                record_source    TEXT NOT NULL,
                PRIMARY KEY (hub_producto_hk, load_date)
            );

            CREATE TABLE IF NOT EXISTS sat_proveedor_detalle (
                hub_proveedor_hk TEXT NOT NULL REFERENCES hub_proveedor(hub_proveedor_hk),
                load_date        TEXT NOT NULL,
                hash_diff        TEXT NOT NULL,
                nombre_proveedor TEXT,
                pais             TEXT,
                fecha_contrato   TEXT,
                record_source    TEXT NOT NULL,
                PRIMARY KEY (hub_proveedor_hk, load_date)
            );

            CREATE TABLE IF NOT EXISTS sat_tienda_detalle (
                hub_tienda_hk    TEXT NOT NULL REFERENCES hub_tienda(hub_tienda_hk),
                load_date        TEXT NOT NULL,
                hash_diff        TEXT NOT NULL,
                nombre_tienda    TEXT,
                region           TEXT,
                direccion        TEXT,
                record_source    TEXT NOT NULL,
                PRIMARY KEY (hub_tienda_hk, load_date)
            );

            CREATE TABLE IF NOT EXISTS sat_venta_detalle (
                link_venta_hk    TEXT NOT NULL REFERENCES link_venta(link_venta_hk),
                load_date        TEXT NOT NULL,
                hash_diff        TEXT NOT NULL,
                fecha_venta      TEXT,
                cantidad         INTEGER,
                precio_unitario  NUMERIC,
                descuento        NUMERIC,
                record_source    TEXT NOT NULL,
                PRIMARY KEY (link_venta_hk, load_date)
            );

            -- Business/Quality Satellite recommended in 'Ideas para los nulos.docx'
            CREATE TABLE IF NOT EXISTS sat_venta_calidad (
                link_venta_hk         TEXT NOT NULL REFERENCES link_venta(link_venta_hk),
                load_date             TEXT NOT NULL,
                hash_diff             TEXT NOT NULL,
                client_status         TEXT NOT NULL,
                null_reason           TEXT NOT NULL,
                raw_customer_id       TEXT,
                anon_client_id        TEXT,
                is_imputed            INTEGER NOT NULL DEFAULT 0,
                imputation_method     TEXT NOT NULL DEFAULT 'NONE',
                imputation_confidence REAL NOT NULL DEFAULT 1.0,
                anomaly_notes         TEXT,
                record_source         TEXT NOT NULL,
                PRIMARY KEY (link_venta_hk, load_date)
            );

            -- 4. STAGING QUARANTINE (Variant E)
            CREATE TABLE IF NOT EXISTS stg_ventas_rechazadas (
                quarantine_id    INTEGER PRIMARY KEY AUTOINCREMENT,
                raw_row          TEXT NOT NULL,
                error_code       TEXT NOT NULL,
                error_detail     TEXT,
                source_system    TEXT NOT NULL,
                load_timestamp   TEXT NOT NULL,
                reprocessed_flag INTEGER NOT NULL DEFAULT 0
            );

            -- 5. DIMENSIONAL DATA MART (Variant A + Variant F)
            CREATE TABLE IF NOT EXISTS dim_cliente (
                client_sk             INTEGER PRIMARY KEY,
                client_id             TEXT NOT NULL UNIQUE,
                hub_cliente_hk        TEXT NOT NULL,
                nombre                TEXT NOT NULL,
                email                 TEXT,
                fecha_nacimiento      TEXT,
                region                TEXT NOT NULL,
                fecha_registro        TEXT,
                preferencia_principal TEXT NOT NULL,
                is_imputed_pref       INTEGER NOT NULL DEFAULT 0,
                imputation_method     TEXT NOT NULL DEFAULT 'NONE',
                imputation_confidence REAL NOT NULL DEFAULT 1.0,
                tipo_miembro          TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS fact_ventas (
                order_id           TEXT PRIMARY KEY,
                client_sk          INTEGER NOT NULL REFERENCES dim_cliente(client_sk),
                product_id         TEXT NOT NULL,
                tienda_id          TEXT NOT NULL,
                fecha_venta        TEXT NOT NULL,
                cantidad           INTEGER NOT NULL,
                precio_unitario    NUMERIC NOT NULL,
                descuento          NUMERIC NOT NULL,
                importe_bruto      NUMERIC NOT NULL,
                importe_neto       NUMERIC NOT NULL,
                client_status      TEXT NOT NULL,
                null_reason        TEXT NOT NULL,
                anon_client_id     TEXT,
                had_metric_anomaly INTEGER NOT NULL DEFAULT 0
            );
            """
        )

    def load(self, payload: ETLPayload) -> dict[str, Any]:
        with closing(sqlite3.connect(self.db_path)) as conn:
            self._init_schema(conn)
            cur = conn.cursor()

            cur.executemany(
                "INSERT OR IGNORE INTO hub_cliente VALUES (?, ?, ?, ?)",
                [(h.hub_cliente_hk, h.customer_id, h.load_date.isoformat(), h.record_source) for h in payload.hub_clientes],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO hub_producto VALUES (?, ?, ?, ?)",
                [(h.hub_producto_hk, h.product_id, h.load_date.isoformat(), h.record_source) for h in payload.hub_productos],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO hub_proveedor VALUES (?, ?, ?, ?)",
                [(h.hub_proveedor_hk, h.proveedor_id, h.load_date.isoformat(), h.record_source) for h in payload.hub_proveedores],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO hub_tienda VALUES (?, ?, ?, ?)",
                [(h.hub_tienda_hk, h.tienda_id, h.load_date.isoformat(), h.record_source) for h in payload.hub_tiendas],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO hub_orden VALUES (?, ?, ?, ?)",
                [(h.hub_orden_hk, h.order_id, h.load_date.isoformat(), h.record_source) for h in payload.hub_ordenes],
            )

            cur.executemany(
                "INSERT OR IGNORE INTO link_producto_proveedor VALUES (?, ?, ?, ?, ?)",
                [
                    (l.link_prod_prov_hk, l.hub_producto_hk, l.hub_proveedor_hk, l.load_date.isoformat(), l.record_source)
                    for l in payload.link_producto_proveedor
                ],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO link_venta VALUES (?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        l.link_venta_hk,
                        l.hub_orden_hk,
                        l.hub_cliente_hk,
                        l.hub_producto_hk,
                        l.hub_tienda_hk,
                        l.load_date.isoformat(),
                        l.record_source,
                    )
                    for l in payload.link_ventas
                ],
            )

            cur.executemany(
                "INSERT OR IGNORE INTO sat_cliente_detalle VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        s.hub_cliente_hk,
                        s.load_date.isoformat(),
                        s.hash_diff,
                        s.nombre,
                        s.email,
                        s.fecha_nacimiento.isoformat() if s.fecha_nacimiento else None,
                        s.region,
                        s.fecha_registro.isoformat() if s.fecha_registro else None,
                        s.record_source,
                    )
                    for s in payload.sat_cliente_detalle
                ],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO sat_cliente_preferencias VALUES (?, ?, ?, ?, ?)",
                [
                    (s.hub_cliente_hk, s.load_date.isoformat(), s.preferencia, s.hash_diff, s.record_source)
                    for s in payload.sat_cliente_preferencias
                ],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO sat_producto_detalle VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        s.hub_producto_hk,
                        s.load_date.isoformat(),
                        s.hash_diff,
                        s.nombre_producto,
                        s.categoria,
                        float(s.precio_base) if s.precio_base is not None else None,
                        s.stock_minimo,
                        s.record_source,
                    )
                    for s in payload.sat_producto_detalle
                ],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO sat_proveedor_detalle VALUES (?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        s.hub_proveedor_hk,
                        s.load_date.isoformat(),
                        s.hash_diff,
                        s.nombre_proveedor,
                        s.pais,
                        s.fecha_contrato.isoformat() if s.fecha_contrato else None,
                        s.record_source,
                    )
                    for s in payload.sat_proveedor_detalle
                ],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO sat_tienda_detalle VALUES (?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        s.hub_tienda_hk,
                        s.load_date.isoformat(),
                        s.hash_diff,
                        s.nombre_tienda,
                        s.region,
                        s.direccion,
                        s.record_source,
                    )
                    for s in payload.sat_tienda_detalle
                ],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO sat_venta_detalle VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        s.link_venta_hk,
                        s.load_date.isoformat(),
                        s.hash_diff,
                        s.fecha_venta.isoformat() if s.fecha_venta else None,
                        s.cantidad,
                        float(s.precio_unitario) if s.precio_unitario is not None else None,
                        float(s.descuento) if s.descuento is not None else None,
                        s.record_source,
                    )
                    for s in payload.sat_venta_detalle
                ],
            )
            cur.executemany(
                "INSERT OR IGNORE INTO sat_venta_calidad VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        s.link_venta_hk,
                        s.load_date.isoformat(),
                        s.hash_diff,
                        s.client_status.value,
                        s.null_reason.value,
                        s.raw_customer_id,
                        s.anon_client_id,
                        s.is_imputed,
                        s.imputation_method,
                        s.imputation_confidence,
                        s.anomaly_notes,
                        s.record_source,
                    )
                    for s in payload.sat_venta_calidad
                ],
            )

            cur.executemany(
                """
                INSERT INTO stg_ventas_rechazadas (raw_row, error_code, error_detail, source_system, load_timestamp, reprocessed_flag)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        json.dumps(q.raw_row, ensure_ascii=False),
                        q.error_code.value,
                        q.error_detail,
                        q.source_system,
                        q.load_timestamp.isoformat(),
                        1 if q.reprocessed_flag else 0,
                    )
                    for q in payload.quarantine_records
                ],
            )

            cur.executemany(
                "INSERT OR REPLACE INTO dim_cliente VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        d.client_sk,
                        d.client_id,
                        d.hub_cliente_hk,
                        d.nombre,
                        d.email,
                        d.fecha_nacimiento.isoformat() if d.fecha_nacimiento else None,
                        d.region,
                        d.fecha_registro.isoformat() if d.fecha_registro else None,
                        d.preferencia_principal,
                        d.is_imputed_pref,
                        d.imputation_method,
                        d.imputation_confidence,
                        d.tipo_miembro,
                    )
                    for d in payload.dim_clientes
                ],
            )
            cur.executemany(
                "INSERT OR REPLACE INTO fact_ventas VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        f.order_id,
                        f.client_sk,
                        f.product_id,
                        f.tienda_id,
                        f.fecha_venta.isoformat(),
                        f.cantidad,
                        float(f.precio_unitario),
                        float(f.descuento),
                        float(f.importe_bruto),
                        float(f.importe_neto),
                        f.client_status,
                        f.null_reason,
                        f.anon_client_id,
                        f.had_metric_anomaly,
                    )
                    for f in payload.fact_ventas
                ],
            )
            conn.commit()

        return {
            "database_path": str(self.db_path),
            "hub_clientes": len(payload.hub_clientes),
            "hub_productos": len(payload.hub_productos),
            "hub_proveedores": len(payload.hub_proveedores),
            "hub_tiendas": len(payload.hub_tiendas),
            "hub_ordenes": len(payload.hub_ordenes),
            "link_producto_proveedor": len(payload.link_producto_proveedor),
            "link_ventas": len(payload.link_ventas),
            "sat_venta_calidad": len(payload.sat_venta_calidad),
            "quarantine_records": len(payload.quarantine_records),
            "dim_clientes": len(payload.dim_clientes),
            "fact_ventas": len(payload.fact_ventas),
        }

    def reconcile_late_arriving_clients(self) -> dict[str, int]:
        """
        Variant D & Section 3 Reconciliation Job:
        Scans pending/broken-FK sales in sat_venta_calidad / fact_ventas / stg_ventas_rechazadas.
        When the missing customer_id now exists in hub_cliente & dim_cliente:
        - Inserts the new reconciled Link_Venta and audit Sat_Venta_Calidad record in Data Vault (without deleting history)
        - Updates Fact_Ventas to point to the positive client_sk and marks stg_ventas_rechazadas.reprocessed_flag = 1.
        """
        now_iso = datetime.now(timezone.utc).isoformat()
        reconciled_count = 0

        with closing(sqlite3.connect(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()

            # Map existing real clients
            cur.execute("SELECT client_id, client_sk, hub_cliente_hk FROM dim_cliente WHERE client_sk > 0")
            real_clients = {row["client_id"]: (row["client_sk"], row["hub_cliente_hk"]) for row in cur.fetchall()}

            # Check unresolved quarantine rows for BROKEN_FK or NULL_CLIENT
            cur.execute(
                """
                SELECT quarantine_id, raw_row
                FROM stg_ventas_rechazadas
                WHERE reprocessed_flag = 0 AND error_code IN ('BROKEN_FK', 'NULL_CLIENT')
                """
            )
            q_rows = cur.fetchall()

            for q in q_rows:
                raw_data = json.loads(q["raw_row"])
                raw_cid = str(raw_data.get("customer_id", "")).strip()
                if raw_cid.endswith(".0"):
                    raw_cid = raw_cid[:-2]
                order_id = str(raw_data.get("order_id", "")).strip()

                if raw_cid in real_clients and order_id:
                    new_sk, new_client_hk = real_clients[raw_cid]

                    # Update Fact_Ventas in Dimensional Mart
                    cur.execute(
                        """
                        UPDATE fact_ventas
                        SET client_sk = ?, client_status = ?, null_reason = ?
                        WHERE order_id = ?
                        """,
                        (new_sk, ClientStatus.IDENTIFIED.value, NullReason.NOT_NULL.value, order_id),
                    )

                    # In Data Vault: create the reconciled Link_Venta + Sat_Venta_Calidad audit record (preserving history)
                    cur.execute(
                        """
                        SELECT lv.hub_orden_hk, lv.hub_producto_hk, lv.hub_tienda_hk
                        FROM link_venta lv
                        JOIN hub_orden ho ON ho.hub_orden_hk = lv.hub_orden_hk
                        WHERE ho.order_id = ?
                        LIMIT 1
                        """,
                        (order_id,),
                    )
                    lv_row = cur.fetchone()
                    if lv_row:
                        new_link_hk = compute_sha256_hex(
                            lv_row["hub_orden_hk"],
                            new_client_hk,
                            lv_row["hub_producto_hk"],
                            lv_row["hub_tienda_hk"],
                        )
                        cur.execute(
                            "INSERT OR IGNORE INTO link_venta VALUES (?, ?, ?, ?, ?, ?, ?)",
                            (
                                new_link_hk,
                                lv_row["hub_orden_hk"],
                                new_client_hk,
                                lv_row["hub_producto_hk"],
                                lv_row["hub_tienda_hk"],
                                now_iso,
                                "RECONCILIATION_JOB",
                            ),
                        )
                        cur.execute(
                            "INSERT OR IGNORE INTO sat_venta_calidad VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            (
                                new_link_hk,
                                now_iso,
                                compute_sha256_hex("RECONCILED", raw_cid, now_iso),
                                ClientStatus.IDENTIFIED.value,
                                NullReason.NOT_NULL.value,
                                raw_cid,
                                None,
                                0,
                                "LATE_RECONCILIATION",
                                1.0,
                                "Reconciled from late-arriving customer",
                                "RECONCILIATION_JOB",
                            ),
                        )

                    cur.execute(
                        "UPDATE stg_ventas_rechazadas SET reprocessed_flag = 1 WHERE quarantine_id = ?",
                        (q["quarantine_id"],),
                    )
                    reconciled_count += 1

            conn.commit()

        return {"reconciled_transactions": reconciled_count}
