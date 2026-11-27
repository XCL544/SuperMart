"""
Null Classification, Deterministic Enrichment, Statistical Imputation, and Data Vault / Data Mart Transformer.
Implements Variants A through G from 'Ideas para los nulos.docx'.
"""

from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from src.domain.entities import (
    DimClienteRow,
    ETLPayload,
    FactVentaRow,
    HubCliente,
    HubOrden,
    HubProducto,
    HubProveedor,
    HubTienda,
    LinkProductoProveedor,
    LinkVenta,
    QuarantineRecord,
    SatClienteDetalle,
    SatClientePreferencia,
    SatProductoDetalle,
    SatProveedorDetalle,
    SatTiendaDetalle,
    SatVentaCalidad,
    SatVentaDetalle,
)
from src.domain.enums import (
    ALL_CLIENT_SENTINELS,
    SENTINEL_ANON_WALKIN,
    STATUS_TO_SENTINEL,
    ClientStatus,
    NullReason,
    QuarantineErrorCode,
)
from src.domain.value_objects import (
    compute_anonymous_transaction_client_id,
    compute_client_hash_key,
    compute_sha256_hex,
)
from src.infrastructure.transformers.cleaners import (
    clean_business_key,
    clean_person_or_entity_name,
    is_null_or_empty,
    normalize_category,
    normalize_country,
    normalize_region,
    parse_decimal,
    parse_flexible_date,
    parse_integer,
)


class SuperMartTransformer:
    """
    Core ETL Transformation Engine implementing:
    - Variant A: Unknown / Sentinel members in Dim_Cliente (-1, -2, -3, -4, -5) & Ghost Records in Hub_Cliente
    - Variant B: Transaction-level non-linkable anonymous key (ANON_<hash>)
    - Variant C: Deterministic enrichment rules (loyalty_card_id, email, phone, documento, channel detection)
    - Variant D: Late-arriving placeholder (PENDING_MATCH) & reconciliation support
    - Variant E: Quarantine routing (stg_ventas_rechazadas) for broken FKs & metric/capture anomalies
    - Variant F: Statistical imputation ONLY for analytical attributes (customer preferences mode by region),
                 with explicit flags (is_imputed, imputation_method, imputation_confidence), NEVER for client identity
    - Variant G: Privacy suppression / pseudonymization handling (ANON_PRIVACY)
    """

    GHOST_LOAD_DATE = datetime(1900, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

    def __init__(self, load_timestamp: datetime | None = None, quarantine_invalid_metrics: bool = True) -> None:
        self.load_timestamp = load_timestamp or datetime.now(timezone.utc)
        self.quarantine_invalid_metrics = quarantine_invalid_metrics

    def transform_all(
        self,
        raw_clientes: list[dict[str, Any]],
        raw_productos: list[dict[str, Any]],
        raw_proveedores: list[dict[str, Any]],
        raw_tiendas: list[dict[str, Any]],
        raw_ventas: list[dict[str, Any]],
    ) -> ETLPayload:
        payload = ETLPayload()

        # 1. Seed Ghost Records in Hub_Cliente & Sentinel Rows in Dim_Cliente (Variant A & Data Vault Zero Keys)
        self._seed_client_ghosts_and_sentinels(payload)

        # 2. Transform Master Entities (Clientes, Proveedores, Tiendas, Productos)
        client_lookup, email_to_cid, region_pref_stats = self._transform_clientes(raw_clientes, payload)
        valid_proveedores = self._transform_proveedores(raw_proveedores, payload)
        valid_tiendas = self._transform_tiendas(raw_tiendas, payload)
        valid_productos = self._transform_productos(raw_productos, valid_proveedores, payload)

        # 3. Transform Transactions (Ventas) with Null Classification, Enrichment, Quarantine & Sat_Venta_Calidad
        self._transform_ventas(
            raw_ventas=raw_ventas,
            client_lookup=client_lookup,
            email_to_cid=email_to_cid,
            valid_productos=valid_productos,
            valid_tiendas=valid_tiendas,
            region_pref_stats=region_pref_stats,
            payload=payload,
        )

        # 4. Calculate Section 5 Control Metrics
        payload.control_metrics = self._compute_control_metrics(payload, len(raw_ventas), len(raw_clientes))
        return payload

    def _seed_client_ghosts_and_sentinels(self, payload: ETLPayload) -> None:
        """Insert Ghost Records into Hub_Cliente and negative SK Sentinel Rows into Dim_Cliente."""
        for sentinel in ALL_CLIENT_SENTINELS:
            payload.hub_clientes.append(
                HubCliente(
                    hub_cliente_hk=sentinel.hash_key,
                    customer_id=sentinel.business_key,
                    load_date=self.GHOST_LOAD_DATE,
                    record_source="SYSTEM_GHOST",
                )
            )
            payload.sat_cliente_detalle.append(
                SatClienteDetalle(
                    hub_cliente_hk=sentinel.hash_key,
                    load_date=self.GHOST_LOAD_DATE,
                    hash_diff=compute_sha256_hex(sentinel.nombre, sentinel.tipo, "UNKNOWN"),
                    nombre=sentinel.nombre,
                    email=None,
                    fecha_nacimiento=None,
                    region="UNKNOWN",
                    fecha_registro=None,
                    record_source="SYSTEM_GHOST",
                )
            )
            payload.dim_clientes.append(
                DimClienteRow(
                    client_sk=sentinel.surrogate_key,
                    client_id=sentinel.business_key,
                    hub_cliente_hk=sentinel.hash_key,
                    nombre=sentinel.nombre,
                    email=None,
                    fecha_nacimiento=None,
                    region="UNKNOWN",
                    fecha_registro=None,
                    preferencia_principal="SIN_PREFERENCIA",
                    is_imputed_pref=0,
                    imputation_method="NONE",
                    imputation_confidence=1.0,
                    tipo_miembro=sentinel.tipo,
                )
            )

    def _transform_clientes(
        self,
        raw_clientes: list[dict[str, Any]],
        payload: ETLPayload,
    ) -> tuple[dict[str, tuple[str, int]], dict[str, str], dict[str, tuple[str, float]]]:
        """
        Transform clientes.json:
        - Normalizes customer_id, nombre, email, region, dates, and preferences.
        - Applies Variant F (Statistical Imputation by Regional Mode) for the 33 clients with empty preferences[],
          tagging them with is_imputed=1, imputation_method='MODE_BY_REGION', and imputation_confidence.
        """
        # Pass 1: Compute regional mode of preferences for Variant F statistical attribute imputation
        region_counts: dict[str, Counter[str]] = defaultdict(Counter)
        global_counts: Counter[str] = Counter()

        cleaned_rows: list[dict[str, Any]] = []
        for row in raw_clientes:
            cid = clean_business_key(row.get("customer_id"))
            if not cid:
                continue
            region = normalize_region(row.get("region"))
            raw_prefs = row.get("preferencias") or []
            if isinstance(raw_prefs, str):
                raw_prefs = [p.strip() for p in raw_prefs.split(",") if p.strip()]
            prefs = []
            for p in raw_prefs:
                norm_p = normalize_category(p)
                if norm_p != "UNKNOWN" and norm_p not in prefs:
                    prefs.append(norm_p)
            for p in prefs:
                region_counts[region][p] += 1
                global_counts[p] += 1

            cleaned_rows.append(
                {
                    "customer_id": cid,
                    "nombre": clean_person_or_entity_name(row.get("nombre")),
                    "email": str(row.get("email")).strip().lower() if not is_null_or_empty(row.get("email")) else None,
                    "fecha_nacimiento": parse_flexible_date(row.get("fecha_nacimiento")),
                    "region": region,
                    "fecha_registro": parse_flexible_date(row.get("fecha_registro")),
                    "preferencias": prefs,
                }
            )

        region_pref_stats: dict[str, tuple[str, float]] = {}
        for reg, counter in region_counts.items():
            if counter:
                top_pref, top_count = counter.most_common(1)[0]
                total_reg = sum(counter.values())
                confidence = round(top_count / total_reg, 4) if total_reg else 0.5
                region_pref_stats[reg] = (top_pref, confidence)

        global_top = global_counts.most_common(1)[0][0] if global_counts else "Hogar"
        global_conf = (
            round(global_counts.most_common(1)[0][1] / sum(global_counts.values()), 4)
            if global_counts
            else 0.5
        )

        # Pass 2: Build Hub_Cliente, Sat_Cliente_Detalle, Sat_Cliente_Preferencias, and Dim_Cliente
        client_lookup: dict[str, tuple[str, int]] = {}
        email_to_cid: dict[str, str] = {}
        seen_cids: set[str] = set()
        next_sk = 1

        for item in cleaned_rows:
            cid = item["customer_id"]
            if cid in seen_cids:
                continue
            seen_cids.add(cid)

            hk = compute_client_hash_key(cid, ClientStatus.IDENTIFIED)
            sk = next_sk
            next_sk += 1
            client_lookup[cid] = (hk, sk)
            if item["email"]:
                email_to_cid[item["email"]] = cid

            payload.hub_clientes.append(
                HubCliente(
                    hub_cliente_hk=hk,
                    customer_id=cid,
                    load_date=self.load_timestamp,
                    record_source="clientes.json",
                )
            )

            h_diff = compute_sha256_hex(
                item["nombre"],
                item["email"],
                item["fecha_nacimiento"],
                item["region"],
                item["fecha_registro"],
            )
            payload.sat_cliente_detalle.append(
                SatClienteDetalle(
                    hub_cliente_hk=hk,
                    load_date=self.load_timestamp,
                    hash_diff=h_diff,
                    nombre=item["nombre"],
                    email=item["email"],
                    fecha_nacimiento=item["fecha_nacimiento"],
                    region=item["region"],
                    fecha_registro=item["fecha_registro"],
                    record_source="clientes.json",
                )
            )

            prefs: list[str] = item["preferencias"]
            if prefs:
                # Real captured preferences in Raw Vault MAS
                for pref in prefs:
                    payload.sat_cliente_preferencias.append(
                        SatClientePreferencia(
                            hub_cliente_hk=hk,
                            load_date=self.load_timestamp,
                            preferencia=pref,
                            hash_diff=compute_sha256_hex(hk, pref),
                            record_source="clientes.json",
                            is_imputed=0,
                            imputation_method="NONE",
                            imputation_confidence=1.0,
                        )
                    )
                primary_pref = prefs[0]
                is_imp = 0
                imp_method = "NONE"
                imp_conf = 1.0
            else:
                # Variant F: Do NOT pollute Raw Vault MAS with fake facts; impute in analytical Dim_Cliente
                # with explicit audit flags (is_imputed = 1, imputation_method = 'MODE_BY_REGION', confidence)
                primary_pref, imp_conf = region_pref_stats.get(item["region"], (global_top, global_conf))
                is_imp = 1
                imp_method = "MODE_BY_REGION"

            payload.dim_clientes.append(
                DimClienteRow(
                    client_sk=sk,
                    client_id=cid,
                    hub_cliente_hk=hk,
                    nombre=item["nombre"] or "SIN_NOMBRE",
                    email=item["email"],
                    fecha_nacimiento=item["fecha_nacimiento"],
                    region=item["region"],
                    fecha_registro=item["fecha_registro"],
                    preferencia_principal=primary_pref,
                    is_imputed_pref=is_imp,
                    imputation_method=imp_method,
                    imputation_confidence=imp_conf,
                    tipo_miembro="Identificado",
                )
            )

        return client_lookup, email_to_cid, region_pref_stats

    def _transform_proveedores(
        self,
        raw_proveedores: list[dict[str, Any]],
        payload: ETLPayload,
    ) -> dict[str, str]:
        """Transform proveedores.xlsx into Hub_Proveedor and Sat_Proveedor_Detalle."""
        valid_proveedores: dict[str, str] = {}
        for row in raw_proveedores:
            prov_id = clean_business_key(row.get("proveedor_id"))
            if not prov_id or prov_id in valid_proveedores:
                continue
            hk = compute_sha256_hex(prov_id)
            valid_proveedores[prov_id] = hk

            nombre = clean_person_or_entity_name(row.get("nombre_proveedor"))
            pais = normalize_country(row.get("pais"))
            fecha_contrato = parse_flexible_date(row.get("fecha_contrato"))

            payload.hub_proveedores.append(
                HubProveedor(
                    hub_proveedor_hk=hk,
                    proveedor_id=prov_id,
                    load_date=self.load_timestamp,
                    record_source="proveedores.xlsx",
                )
            )
            payload.sat_proveedor_detalle.append(
                SatProveedorDetalle(
                    hub_proveedor_hk=hk,
                    load_date=self.load_timestamp,
                    hash_diff=compute_sha256_hex(nombre, pais, fecha_contrato),
                    nombre_proveedor=nombre,
                    pais=pais,
                    fecha_contrato=fecha_contrato,
                    record_source="proveedores.xlsx",
                )
            )
        return valid_proveedores

    def _transform_tiendas(
        self,
        raw_tiendas: list[dict[str, Any]],
        payload: ETLPayload,
    ) -> dict[str, str]:
        """Transform tiendas.xlsx into Hub_Tienda and Sat_Tienda_Detalle."""
        valid_tiendas: dict[str, str] = {}
        for row in raw_tiendas:
            tienda_id = clean_business_key(row.get("tienda_id"))
            if not tienda_id or tienda_id in valid_tiendas:
                continue
            hk = compute_sha256_hex(tienda_id)
            valid_tiendas[tienda_id] = hk

            nombre = str(row.get("nombre_tienda")).strip() if not is_null_or_empty(row.get("nombre_tienda")) else None
            region = normalize_region(row.get("region"))
            direccion = str(row.get("direccion")).strip() if not is_null_or_empty(row.get("direccion")) else None

            payload.hub_tiendas.append(
                HubTienda(
                    hub_tienda_hk=hk,
                    tienda_id=tienda_id,
                    load_date=self.load_timestamp,
                    record_source="tiendas.xlsx",
                )
            )
            payload.sat_tienda_detalle.append(
                SatTiendaDetalle(
                    hub_tienda_hk=hk,
                    load_date=self.load_timestamp,
                    hash_diff=compute_sha256_hex(nombre, region, direccion),
                    nombre_tienda=nombre,
                    region=region,
                    direccion=direccion,
                    record_source="tiendas.xlsx",
                )
            )
        return valid_tiendas

    def _transform_productos(
        self,
        raw_productos: list[dict[str, Any]],
        valid_proveedores: dict[str, str],
        payload: ETLPayload,
    ) -> dict[str, str]:
        """Transform productos.xlsx into Hub_Producto, Sat_Producto_Detalle, and Link_Producto_Proveedor."""
        valid_productos: dict[str, str] = {}
        seen_links: set[str] = set()

        for row in raw_productos:
            prod_id = clean_business_key(row.get("product_id"))
            if not prod_id or prod_id in valid_productos:
                continue
            prod_hk = compute_sha256_hex(prod_id)
            valid_productos[prod_id] = prod_hk

            nombre = str(row.get("nombre_producto")).strip() if not is_null_or_empty(row.get("nombre_producto")) else None
            categoria = normalize_category(row.get("categoria"))
            precio_base = parse_decimal(row.get("precio_base"), "0.01")
            stock_minimo = parse_integer(row.get("stock_minimo"))
            prov_id = clean_business_key(row.get("proveedor_id"))

            payload.hub_productos.append(
                HubProducto(
                    hub_producto_hk=prod_hk,
                    product_id=prod_id,
                    load_date=self.load_timestamp,
                    record_source="productos.xlsx",
                )
            )
            payload.sat_producto_detalle.append(
                SatProductoDetalle(
                    hub_producto_hk=prod_hk,
                    load_date=self.load_timestamp,
                    hash_diff=compute_sha256_hex(nombre, categoria, precio_base, stock_minimo),
                    nombre_producto=nombre,
                    categoria=categoria,
                    precio_base=precio_base,
                    stock_minimo=stock_minimo,
                    record_source="productos.xlsx",
                )
            )

            if prov_id and prov_id in valid_proveedores:
                prov_hk = valid_proveedores[prov_id]
                link_hk = compute_sha256_hex(prod_id, prov_id)
                if link_hk not in seen_links:
                    seen_links.add(link_hk)
                    payload.link_producto_proveedor.append(
                        LinkProductoProveedor(
                            link_prod_prov_hk=link_hk,
                            hub_producto_hk=prod_hk,
                            hub_proveedor_hk=prov_hk,
                            load_date=self.load_timestamp,
                            record_source="productos.xlsx",
                        )
                    )
        return valid_productos

    def _classify_and_enrich_client(
        self,
        row: dict[str, Any],
        client_lookup: dict[str, tuple[str, int]],
        email_to_cid: dict[str, str],
    ) -> tuple[str | None, str, int, ClientStatus, NullReason, str | None, QuarantineErrorCode | None]:
        """
        Execute Section 1-3 hybrid flow for customer_id:
        1. Check raw customer_id
        2. Variant G: Check privacy suppression markers ('PRIVACY', 'GDPR', 'ANON', 'SUPPRESSED')
        3. Variant D: Check late-arriving markers ('LATE', 'PENDING')
        4. Variant C: Deterministic enrichment (email, loyalty_card_id) before falling back to anonymous/unknown
        5. Variant A & B: Assign Sentinel SK + Ghost HK + Transaction-level ANON_<hash>
        6. Variant E: Detect broken FKs for Quarantine routing
        """
        raw_cid_val = row.get("customer_id")
        raw_str = str(raw_cid_val).strip().upper() if raw_cid_val is not None else ""

        # Variant G: Privacy suppression
        if raw_str in ("PRIVACY", "ANON_PRIVACY", "GDPR", "REDACTADO", "SUPPRESSED") or str(
            row.get("privacy_opt_out", "")
        ).lower() in ("true", "1", "yes"):
            sentinel = STATUS_TO_SENTINEL[ClientStatus.ANON_PRIVACY]
            anon_id = compute_anonymous_transaction_client_id(
                row.get("tienda_id"), row.get("order_id"), row.get("fecha"), pos_id="PRIVACY_SALT"
            )
            return (
                None,
                sentinel.hash_key,
                sentinel.surrogate_key,
                ClientStatus.ANON_PRIVACY,
                NullReason.PRIVACY_SUPPRESSED,
                anon_id,
                None,
            )

        # Variant D: Explicit late-arriving marker
        if raw_str in ("PENDING", "PENDING_MATCH", "LATE"):
            sentinel = STATUS_TO_SENTINEL[ClientStatus.PENDING_MATCH]
            return (
                None,
                sentinel.hash_key,
                sentinel.surrogate_key,
                ClientStatus.PENDING_MATCH,
                NullReason.LATE_ARRIVING,
                None,
                None,
            )

        cleaned_cid = clean_business_key(raw_cid_val)

        # Variant C: Deterministic enrichment if customer_id is missing
        if not cleaned_cid:
            # Rule C.1: Deterministic match by email if present on transaction
            tx_email = str(row.get("email", "")).strip().lower()
            if tx_email and tx_email in email_to_cid:
                recovered_cid = email_to_cid[tx_email]
                hk, sk = client_lookup[recovered_cid]
                return (
                    recovered_cid,
                    hk,
                    sk,
                    ClientStatus.IDENTIFIED,
                    NullReason.NOT_NULL,
                    None,
                    None,
                )

            # Rule C.2: Deterministic match by loyalty_card_id if present on transaction
            loyalty_id = clean_business_key(row.get("loyalty_card_id"))
            if loyalty_id and loyalty_id in client_lookup:
                hk, sk = client_lookup[loyalty_id]
                return (
                    loyalty_id,
                    hk,
                    sk,
                    ClientStatus.IDENTIFIED,
                    NullReason.NOT_NULL,
                    None,
                    None,
                )

            # Variant B: Generate transaction-level non-linkable anonymous ID
            anon_id = compute_anonymous_transaction_client_id(
                row.get("tienda_id"), row.get("order_id"), row.get("fecha")
            )

            # Rule C.3 / Variant A: Channel-based distinction between ANON_WALKIN (physical store) and UNKNOWN_MISSING
            canal = str(row.get("canal", "")).strip().upper()
            has_tienda = not is_null_or_empty(row.get("tienda_id"))
            if canal == "ONLINE":
                sentinel = STATUS_TO_SENTINEL[ClientStatus.UNKNOWN_MISSING]
                return (
                    None,
                    sentinel.hash_key,
                    sentinel.surrogate_key,
                    ClientStatus.UNKNOWN_MISSING,
                    NullReason.MISSING_AT_POS,
                    anon_id,
                    QuarantineErrorCode.NULL_CLIENT,
                )

            if has_tienda and canal in ("", "TIENDA", "FISICA", "POS", "MOSTRADOR"):
                sentinel = SENTINEL_ANON_WALKIN
                return (
                    None,
                    sentinel.hash_key,
                    sentinel.surrogate_key,
                    ClientStatus.ANON_WALKIN,
                    NullReason.WALKIN_NO_LOYALTY,
                    anon_id,
                    None,
                )

            sentinel = STATUS_TO_SENTINEL[ClientStatus.UNKNOWN_MISSING]
            return (
                None,
                sentinel.hash_key,
                sentinel.surrogate_key,
                ClientStatus.UNKNOWN_MISSING,
                NullReason.MISSING_AT_POS,
                anon_id,
                None,
            )

        # Customer ID is present -> Check if it exists in Hub_Cliente / Dim_Cliente
        if cleaned_cid in client_lookup:
            hk, sk = client_lookup[cleaned_cid]
            return (
                cleaned_cid,
                hk,
                sk,
                ClientStatus.IDENTIFIED,
                NullReason.NOT_NULL,
                None,
                None,
            )

        # Broken Foreign Key (Variant E + UNKNOWN_BROKEN_FK)
        sentinel = STATUS_TO_SENTINEL[ClientStatus.UNKNOWN_BROKEN_FK]
        anon_id = compute_anonymous_transaction_client_id(
            row.get("tienda_id"), row.get("order_id"), row.get("fecha")
        )
        return (
            cleaned_cid,
            sentinel.hash_key,
            sentinel.surrogate_key,
            ClientStatus.UNKNOWN_BROKEN_FK,
            NullReason.BROKEN_FK,
            anon_id,
            QuarantineErrorCode.BROKEN_FK,
        )

    def _transform_ventas(
        self,
        raw_ventas: list[dict[str, Any]],
        client_lookup: dict[str, tuple[str, int]],
        email_to_cid: dict[str, str],
        valid_productos: dict[str, str],
        valid_tiendas: dict[str, str],
        region_pref_stats: dict[str, tuple[str, float]],
        payload: ETLPayload,
    ) -> None:
        """Transform ventas.csv into Hub_Orden, Link_Venta, Sat_Venta_Detalle, Sat_Venta_Calidad, Quarantine, and Fact_Ventas."""
        seen_orders: set[str] = set()
        seen_links: set[str] = set()

        for row in raw_ventas:
            order_id = clean_business_key(row.get("order_id"))
            prod_id = clean_business_key(row.get("product_id"))
            tienda_id = clean_business_key(row.get("tienda_id"))
            fecha_venta = parse_flexible_date(row.get("fecha"))
            raw_cantidad = parse_integer(row.get("cantidad"))
            precio_unitario = parse_decimal(row.get("precio_unitario"), "0.01")
            raw_descuento = parse_decimal(row.get("descuento"), "0.0001")

            # Structural validation
            if not order_id or not prod_id or not tienda_id or fecha_venta is None:
                payload.quarantine_records.append(
                    QuarantineRecord(
                        raw_row=dict(row),
                        error_code=QuarantineErrorCode.INVALID_FORMAT,
                        error_detail="Missing required structural key (order_id, product_id, tienda_id, or fecha)",
                        source_system="ventas.csv",
                        load_timestamp=self.load_timestamp,
                    )
                )
                continue

            if prod_id not in valid_productos or tienda_id not in valid_tiendas:
                payload.quarantine_records.append(
                    QuarantineRecord(
                        raw_row=dict(row),
                        error_code=QuarantineErrorCode.BROKEN_FK,
                        error_detail=f"Broken product_id ({prod_id}) or tienda_id ({tienda_id}) FK",
                        source_system="ventas.csv",
                        load_timestamp=self.load_timestamp,
                    )
                )
                continue

            # Classify and enrich customer_id
            (
                resolved_cid,
                client_hk,
                client_sk,
                client_status,
                null_reason,
                anon_client_id,
                client_q_error,
            ) = self._classify_and_enrich_client(row, client_lookup, email_to_cid)

            if client_q_error is not None:
                payload.quarantine_records.append(
                    QuarantineRecord(
                        raw_row=dict(row),
                        error_code=client_q_error,
                        error_detail=f"Customer null/FK issue: status={client_status.value}, raw_id={row.get('customer_id')}",
                        source_system="ventas.csv",
                        load_timestamp=self.load_timestamp,
                    )
                )

            # Detect metric capture errors (negative quantities or out-of-range discounts [0, 1])
            anomalies: list[str] = []
            cantidad = raw_cantidad if raw_cantidad is not None else 0
            descuento = raw_descuento if raw_descuento is not None else Decimal("0.0000")
            precio = precio_unitario if precio_unitario is not None else Decimal("0.00")

            if cantidad <= 0:
                anomalies.append(f"NEGATIVE_OR_ZERO_QTY({cantidad})")
            if descuento < Decimal("0") or descuento > Decimal("1"):
                anomalies.append(f"OUT_OF_RANGE_DISCOUNT({descuento})")
            if precio <= Decimal("0"):
                anomalies.append(f"INVALID_UNIT_PRICE({precio})")

            if anomalies:
                payload.quarantine_records.append(
                    QuarantineRecord(
                        raw_row=dict(row),
                        error_code=QuarantineErrorCode.OUT_OF_RANGE_METRIC,
                        error_detail="; ".join(anomalies),
                        source_system="ventas.csv",
                        load_timestamp=self.load_timestamp,
                    )
                )

            # Raw Vault preserves auditability of all syntactically linkable transactions
            orden_hk = compute_sha256_hex(order_id)
            if order_id not in seen_orders:
                seen_orders.add(order_id)
                payload.hub_ordenes.append(
                    HubOrden(
                        hub_orden_hk=orden_hk,
                        order_id=order_id,
                        load_date=self.load_timestamp,
                        record_source="ventas.csv",
                    )
                )

            prod_hk = valid_productos[prod_id]
            tienda_hk = valid_tiendas[tienda_id]
            link_venta_hk = compute_sha256_hex(orden_hk, client_hk, prod_hk, tienda_hk)

            if link_venta_hk not in seen_links:
                seen_links.add(link_venta_hk)
                payload.link_ventas.append(
                    LinkVenta(
                        link_venta_hk=link_venta_hk,
                        hub_orden_hk=orden_hk,
                        hub_cliente_hk=client_hk,
                        hub_producto_hk=prod_hk,
                        hub_tienda_hk=tienda_hk,
                        load_date=self.load_timestamp,
                        record_source="ventas.csv",
                    )
                )

                # Raw Vault Sat_Venta_Detalle keeps original parsed values without overwriting history
                payload.sat_venta_detalle.append(
                    SatVentaDetalle(
                        link_venta_hk=link_venta_hk,
                        load_date=self.load_timestamp,
                        hash_diff=compute_sha256_hex(fecha_venta, cantidad, precio, descuento),
                        fecha_venta=fecha_venta,
                        cantidad=cantidad,
                        precio_unitario=precio,
                        descuento=descuento,
                        record_source="ventas.csv",
                    )
                )

                anomaly_str = "; ".join(anomalies) if anomalies else None
                payload.sat_venta_calidad.append(
                    SatVentaCalidad(
                        link_venta_hk=link_venta_hk,
                        load_date=self.load_timestamp,
                        hash_diff=compute_sha256_hex(
                            client_status.value, null_reason.value, anon_client_id, anomaly_str
                        ),
                        client_status=client_status,
                        null_reason=null_reason,
                        raw_customer_id=str(row.get("customer_id")).strip() if row.get("customer_id") is not None else None,
                        anon_client_id=anon_client_id,
                        is_imputed=0,
                        imputation_method="NONE",
                        imputation_confidence=1.0,
                        anomaly_notes=anomaly_str,
                        record_source="ventas.csv",
                    )
                )

            # Data Mart Fact_Ventas: preserve sales using sentinel client_sk (-1, -2, -3, -4, -5),
            # while normalizing out-of-range analytical metrics or filtering quarantined metric errors
            dm_cantidad = abs(cantidad) if cantidad != 0 else 1
            if descuento < Decimal("0"):
                dm_descuento = Decimal("0.0000")
            elif descuento > Decimal("1"):
                # E.g. 1.5 or 2.0 in dirty POS data -> clamp or treat as percentage / 100
                dm_descuento = (descuento / Decimal("100")).quantize(Decimal("0.0001")) if descuento <= Decimal("100") else Decimal("0.0000")
            else:
                dm_descuento = descuento

            importe_bruto = (Decimal(dm_cantidad) * precio).quantize(Decimal("0.01"))
            importe_neto = (importe_bruto * (Decimal("1.0000") - dm_descuento)).quantize(Decimal("0.01"))

            payload.fact_ventas.append(
                FactVentaRow(
                    order_id=order_id,
                    client_sk=client_sk,
                    product_id=prod_id,
                    tienda_id=tienda_id,
                    fecha_venta=fecha_venta,
                    cantidad=dm_cantidad,
                    precio_unitario=precio,
                    descuento=dm_descuento,
                    importe_bruto=importe_bruto,
                    importe_neto=importe_neto,
                    client_status=client_status.value,
                    null_reason=null_reason.value,
                    anon_client_id=anon_client_id,
                    had_metric_anomaly=1 if anomalies else 0,
                )
            )

    def _compute_control_metrics(
        self,
        payload: ETLPayload,
        total_raw_ventas: int,
        total_raw_clientes: int,
    ) -> dict[str, Any]:
        """Compute Section 5 Control Metrics required by 'Ideas para los nulos.docx'."""
        status_counts: Counter[str] = Counter(s.client_status.value for s in payload.sat_venta_calidad)
        quarantine_counts: Counter[str] = Counter(q.error_code.value for q in payload.quarantine_records)
        total_valid_sales = len(payload.sat_venta_calidad) or 1

        imputed_clients = sum(1 for c in payload.dim_clientes if c.client_sk > 0 and c.is_imputed_pref == 1)

        return {
            "total_raw_ventas": total_raw_ventas,
            "total_loaded_ventas": len(payload.link_ventas),
            "total_raw_clientes": total_raw_clientes,
            "total_loaded_clientes_real": sum(1 for c in payload.dim_clientes if c.client_sk > 0),
            "total_sentinel_members": sum(1 for c in payload.dim_clientes if c.client_sk < 0),
            "clientes_imputed_preferences_count": imputed_clients,
            "pct_clientes_imputed_preferences": round((imputed_clients / max(total_raw_clientes, 1)) * 100, 2),
            "ventas_by_client_status": dict(status_counts),
            "pct_ventas_identified": round((status_counts[ClientStatus.IDENTIFIED.value] / total_valid_sales) * 100, 2),
            "pct_ventas_anon_walkin": round((status_counts[ClientStatus.ANON_WALKIN.value] / total_valid_sales) * 100, 2),
            "pct_ventas_unknown_missing": round(
                (status_counts[ClientStatus.UNKNOWN_MISSING.value] / total_valid_sales) * 100, 2
            ),
            "pct_ventas_broken_fk": round(
                (status_counts[ClientStatus.UNKNOWN_BROKEN_FK.value] / total_valid_sales) * 100, 2
            ),
            "quarantine_total_records": len(payload.quarantine_records),
            "quarantine_by_error_code": dict(quarantine_counts),
        }
