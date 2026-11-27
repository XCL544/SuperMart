"""
Automated Unit & Integration Test Suite for SuperMart Clean Architecture ETL.
Verifies:
1. Multi-format Extractors (CSV, TSV, JSON, JSONL, XLSX, XML, SQLite).
2. SHA-256 Hash Key & Ghost Record Zero Key determinism.
3. All Null Handling Variants (Variants A through G from 'Ideas para los nulos.docx').
4. Late-arriving Customer Reconciliation Job (Variant D).
5. End-to-end Pipeline execution on the actual SuperMart 'Fuentes de datos'.
"""

import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from src.application.etl_pipeline import ETLSourceConfig, SuperMartETLPipeline
from src.domain.enums import (
    GHOST_HASH_KEY_BROKEN_FK,
    GHOST_HASH_KEY_PRIVACY,
    GHOST_HASH_KEY_WALKIN,
    ZERO_HASH_KEY_UNKNOWN,
    ClientStatus,
)
from src.domain.value_objects import compute_client_hash_key, compute_sha256_hex
from src.infrastructure.extractors.factory import ExtractorFactory
from src.infrastructure.loaders.sqlite_loader import SqliteWarehouseLoader
from src.infrastructure.transformers.supermart_transformer import SuperMartTransformer


class TestSuperMartETL(unittest.TestCase):
    def setUp(self) -> None:
        self.factory = ExtractorFactory()
        self.transformer = SuperMartTransformer()
        self.base_dir = Path(__file__).resolve().parent.parent
        data_dir = self.base_dir / "data"
        self.fuentes_dir = data_dir if data_dir.exists() else (self.base_dir / "Fuentes de datos")

    def test_hash_key_determinism_and_normalization(self) -> None:
        """Verify TRIM, UPPER, NULL replacement, and strong delimiter '||' in SHA-256 Hash Keys."""
        hk1 = compute_sha256_hex(" 12345 ")
        hk2 = compute_sha256_hex("12345")
        self.assertEqual(len(hk1), 64)
        self.assertEqual(hk1, hk2)

        # Delimiter collision prevention: '123' + '45' != '12' + '345'
        self.assertNotEqual(compute_sha256_hex("123", "45"), compute_sha256_hex("12", "345"))

        # Ghost record Zero Key for missing client
        ghost_hk = compute_client_hash_key(None, ClientStatus.UNKNOWN_MISSING)
        self.assertEqual(ghost_hk, ZERO_HASH_KEY_UNKNOWN)

    def test_future_format_extractors_xml_jsonl_tsv_sqlite(self) -> None:
        """Verify additional future-ready extractors (.xml, .jsonl, .tsv, .sqlite)."""
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)

            # 1. XML
            xml_file = tmp_path / "proveedores_extra.xml"
            xml_file.write_text(
                """<?xml version="1.0" encoding="UTF-8"?>
                <proveedores>
                    <proveedor proveedor_id="101">
                        <nombre_proveedor>Distribuidora XML S.A.</nombre_proveedor>
                        <pais>Mexico</pais>
                        <fecha_contrato>2024-01-15</fecha_contrato>
                    </proveedor>
                </proveedores>
                """,
                encoding="utf-8",
            )
            xml_rows = self.factory.extract(xml_file)
            self.assertEqual(len(xml_rows), 1)
            self.assertEqual(xml_rows[0]["proveedor_id"], "101")
            self.assertEqual(xml_rows[0]["nombre_proveedor"], "Distribuidora XML S.A.")

            # 2. JSONL (.jsonl)
            jsonl_file = tmp_path / "eventos.jsonl"
            jsonl_file.write_text(
                '{"order_id": "901", "customer_id": "10"}\n{"order_id": "902", "customer_id": null}\n',
                encoding="utf-8",
            )
            jsonl_rows = self.factory.extract(jsonl_file)
            self.assertEqual(len(jsonl_rows), 2)
            self.assertEqual(jsonl_rows[0]["order_id"], "901")

            # 3. TSV (.tsv)
            tsv_file = tmp_path / "tiendas.tsv"
            tsv_file.write_text("tienda_id\tnombre_tienda\tregion\n1\tTienda TSV\tCentro\n", encoding="utf-8")
            tsv_rows = self.factory.extract(tsv_file)
            self.assertEqual(len(tsv_rows), 1)
            self.assertEqual(tsv_rows[0]["nombre_tienda"], "Tienda TSV")

            # 4. SQLite (.db)
            db_file = tmp_path / "pos_local.db"
            with closing(sqlite3.connect(db_file)) as conn:
                conn.execute("CREATE TABLE pos_sales (order_id TEXT, amount REAL)")
                conn.execute("INSERT INTO pos_sales VALUES ('ORD-1', 99.5)")
                conn.commit()
            db_rows = self.factory.extract(f"{db_file}::pos_sales")
            self.assertEqual(len(db_rows), 1)
            self.assertEqual(db_rows[0]["order_id"], "ORD-1")

    def test_all_null_handling_variants_a_through_g(self) -> None:
        """Verify Variants A, B, C, D, E, F, G and Late-Arriving Reconciliation."""
        raw_clientes = [
            {
                "customer_id": 1,
                "nombre": "ana pérez",
                "email": "ana@mail.com",
                "fecha_nacimiento": "1990-05-10",
                "region": "Occ",
                "fecha_registro": "2022-01-01",
                "preferencias": ["Hogar", "Limpieza"],
            },
            {
                "customer_id": 2,
                "nombre": "carlos ruiz",
                "email": "carlos@mail.com",
                "fecha_nacimiento": "15/08/1985",
                "region": "occidente",
                "fecha_registro": "2022-03-01",
                "preferencias": [],  # Empty preferences -> Variant F regional mode imputation
            },
        ]
        raw_proveedores = [{"proveedor_id": "1", "nombre_proveedor": "Prov 1", "pais": "Peru", "fecha_contrato": "2021-01-01"}]
        raw_tiendas = [{"tienda_id": "1", "nombre_tienda": "Tienda 1", "region": "Occidente", "direccion": "Calle 1"}]
        raw_productos = [
            {
                "product_id": "10",
                "nombre_producto": "Prod 10",
                "categoria": "hogar",
                "precio_base": "50,25",
                "proveedor_id": "1",
                "stock_minimo": "5",
            }
        ]
        raw_ventas = [
            # 1. Identified customer
            {"order_id": "1", "fecha": "2023-06-01", "customer_id": "1.0", "product_id": "10", "cantidad": "2", "precio_unitario": "50.25", "descuento": "0.10", "tienda_id": "1"},
            # 2. Walk-in anonymous store sale (Variant A: SK=-2, Variant B: ANON_<hash>)
            {"order_id": "2", "fecha": "2023-06-02", "customer_id": "", "product_id": "10", "cantidad": "1", "precio_unitario": "$50.25", "descuento": "0.0", "tienda_id": "1"},
            # 3. Deterministic enrichment by email when customer_id is null (Variant C)
            {"order_id": "3", "fecha": "2023-06-03", "customer_id": "", "email": "carlos@mail.com", "product_id": "10", "cantidad": "3", "precio_unitario": "50.25", "descuento": "0.0", "tienda_id": "1"},
            # 4. Broken FK customer_id=999 -> Quarantine + Sentinel SK=-4 (Variant E)
            {"order_id": "4", "fecha": "2023-06-04", "customer_id": "999", "product_id": "10", "cantidad": "1", "precio_unitario": "50.25", "descuento": "0.0", "tienda_id": "1"},
            # 5. Privacy suppressed customer -> Sentinel SK=-3 (Variant G)
            {"order_id": "5", "fecha": "2023-06-05", "customer_id": "ANON_PRIVACY", "product_id": "10", "cantidad": "1", "precio_unitario": "50.25", "descuento": "0.0", "tienda_id": "1"},
        ]

        payload = self.transformer.transform_all(
            raw_clientes=raw_clientes,
            raw_productos=raw_productos,
            raw_proveedores=raw_proveedores,
            raw_tiendas=raw_tiendas,
            raw_ventas=raw_ventas,
        )

        # Check Variant F: Customer 2 had empty preferences -> imputed in Dim_Cliente with is_imputed_pref=1
        dim_c2 = next(d for d in payload.dim_clientes if d.client_id == "2")
        self.assertEqual(dim_c2.is_imputed_pref, 1)
        self.assertEqual(dim_c2.imputation_method, "MODE_BY_REGION")
        self.assertIn(dim_c2.preferencia_principal, ("Hogar", "Limpieza"))

        # Check Sales classifications
        fv_by_order = {f.order_id: f for f in payload.fact_ventas}
        self.assertEqual(fv_by_order["1"].client_status, ClientStatus.IDENTIFIED.value)
        self.assertGreater(fv_by_order["1"].client_sk, 0)

        self.assertEqual(fv_by_order["2"].client_status, ClientStatus.ANON_WALKIN.value)
        self.assertEqual(fv_by_order["2"].client_sk, -2)
        self.assertTrue(fv_by_order["2"].anon_client_id.startswith("ANON_"))

        # Order 3 recovered customer 2 deterministically via email!
        self.assertEqual(fv_by_order["3"].client_status, ClientStatus.IDENTIFIED.value)
        self.assertEqual(fv_by_order["3"].client_sk, dim_c2.client_sk)

        # Order 4 has broken FK -> SK=-4 and routed to quarantine
        self.assertEqual(fv_by_order["4"].client_status, ClientStatus.UNKNOWN_BROKEN_FK.value)
        self.assertEqual(fv_by_order["4"].client_sk, -4)

        # Order 5 privacy suppressed -> SK=-3
        self.assertEqual(fv_by_order["5"].client_status, ClientStatus.ANON_PRIVACY.value)
        self.assertEqual(fv_by_order["5"].client_sk, -3)

        # Test Variant D Late-Arriving Customer Reconciliation in SQLite
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test_wh.db"
            loader = SqliteWarehouseLoader(db_path)
            loader.load(payload)

            # Now late-arriving customer 999 arrives!
            with closing(sqlite3.connect(db_path)) as conn:
                hk_999 = compute_sha256_hex("999")
                conn.execute("INSERT INTO hub_cliente VALUES (?, '999', '2023-06-10T00:00:00Z', 'late.json')", (hk_999,))
                conn.execute(
                    "INSERT INTO dim_cliente VALUES (999, '999', ?, 'Cliente Tardio 999', 'c999@mail.com', '1990-01-01', 'Centro', '2023-06-10', 'Hogar', 0, 'NONE', 1.0, 'Identificado')",
                    (hk_999,),
                )
                conn.commit()

            rec_result = loader.reconcile_late_arriving_clients()
            self.assertEqual(rec_result["reconciled_transactions"], 1)

            with closing(sqlite3.connect(db_path)) as conn:
                row = conn.execute("SELECT client_sk, client_status FROM fact_ventas WHERE order_id = '4'").fetchone()
                self.assertEqual(row[0], 999)
                self.assertEqual(row[1], ClientStatus.IDENTIFIED.value)

    def test_real_fuentes_de_datos_end_to_end(self) -> None:
        """Run full pipeline against the actual SuperMart files in 'Fuentes de datos'."""
        config = ETLSourceConfig.from_directory(self.fuentes_dir)
        pipeline = SuperMartETLPipeline()
        payload, _ = pipeline.run(config)

        metrics = payload.control_metrics
        self.assertEqual(metrics["total_raw_clientes"], 200)
        self.assertEqual(metrics["total_loaded_clientes_real"], 200)
        self.assertEqual(metrics["total_sentinel_members"], 5)
        self.assertEqual(metrics["clientes_imputed_preferences_count"], 33)
        self.assertEqual(metrics["total_raw_ventas"], 500)
        self.assertEqual(metrics["total_loaded_ventas"], 500)
        self.assertEqual(metrics["ventas_by_client_status"]["IDENTIFIED"], 457)
        self.assertEqual(metrics["ventas_by_client_status"]["ANON_WALKIN"], 43)


if __name__ == "__main__":
    unittest.main()
