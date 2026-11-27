"""Core Domain Entities for SuperMart Data Vault 2.0, Business Vault, Quarantine, and Data Mart."""

from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from src.domain.enums import ClientStatus, NullReason, QuarantineErrorCode


# =============================================================================
# 1. DATA VAULT 2.0 - HUBS
# =============================================================================


@dataclass(frozen=True)
class HubCliente:
    hub_cliente_hk: str
    customer_id: str
    load_date: datetime
    record_source: str


@dataclass(frozen=True)
class HubProducto:
    hub_producto_hk: str
    product_id: str
    load_date: datetime
    record_source: str


@dataclass(frozen=True)
class HubProveedor:
    hub_proveedor_hk: str
    proveedor_id: str
    load_date: datetime
    record_source: str


@dataclass(frozen=True)
class HubTienda:
    hub_tienda_hk: str
    tienda_id: str
    load_date: datetime
    record_source: str


@dataclass(frozen=True)
class HubOrden:
    hub_orden_hk: str
    order_id: str
    load_date: datetime
    record_source: str


# =============================================================================
# 2. DATA VAULT 2.0 - LINKS
# =============================================================================


@dataclass(frozen=True)
class LinkProductoProveedor:
    link_prod_prov_hk: str
    hub_producto_hk: str
    hub_proveedor_hk: str
    load_date: datetime
    record_source: str


@dataclass(frozen=True)
class LinkVenta:
    link_venta_hk: str
    hub_orden_hk: str
    hub_cliente_hk: str
    hub_producto_hk: str
    hub_tienda_hk: str
    load_date: datetime
    record_source: str


# =============================================================================
# 3. DATA VAULT 2.0 - SATELLITES (Raw Vault & Business/Quality Satellites)
# =============================================================================


@dataclass(frozen=True)
class SatClienteDetalle:
    hub_cliente_hk: str
    load_date: datetime
    hash_diff: str
    nombre: str | None
    email: str | None
    fecha_nacimiento: date | None
    region: str | None
    fecha_registro: date | None
    record_source: str


@dataclass(frozen=True)
class SatClientePreferencia:
    hub_cliente_hk: str
    load_date: datetime
    preferencia: str
    hash_diff: str
    record_source: str
    is_imputed: int = 0
    imputation_method: str = "NONE"
    imputation_confidence: float = 1.0


@dataclass(frozen=True)
class SatProductoDetalle:
    hub_producto_hk: str
    load_date: datetime
    hash_diff: str
    nombre_producto: str | None
    categoria: str | None
    precio_base: Decimal | None
    stock_minimo: int | None
    record_source: str


@dataclass(frozen=True)
class SatProveedorDetalle:
    hub_proveedor_hk: str
    load_date: datetime
    hash_diff: str
    nombre_proveedor: str | None
    pais: str | None
    fecha_contrato: date | None
    record_source: str


@dataclass(frozen=True)
class SatTiendaDetalle:
    hub_tienda_hk: str
    load_date: datetime
    hash_diff: str
    nombre_tienda: str | None
    region: str | None
    direccion: str | None
    record_source: str


@dataclass(frozen=True)
class SatVentaDetalle:
    link_venta_hk: str
    load_date: datetime
    hash_diff: str
    fecha_venta: date | None
    cantidad: int | None
    precio_unitario: Decimal | None
    descuento: Decimal | None
    record_source: str


@dataclass(frozen=True)
class SatVentaCalidad:
    """
    Quality & Null Auditing Satellite (recommended in Section 3 & 4 of Ideas para los nulos.docx).
    Keeps Raw Vault immutable while tracking null classification, anonymous transaction keys,
    deterministic enrichment, and statistical imputation flags.
    """

    link_venta_hk: str
    load_date: datetime
    hash_diff: str
    client_status: ClientStatus
    null_reason: NullReason
    raw_customer_id: str | None
    anon_client_id: str | None
    is_imputed: int
    imputation_method: str
    imputation_confidence: float
    anomaly_notes: str | None
    record_source: str


# =============================================================================
# 4. STAGING QUARANTINE & DIMENSIONAL DATA MART ENTITIES
# =============================================================================


@dataclass(frozen=True)
class QuarantineRecord:
    """Quarantined record from Variant E (stg_ventas_rechazadas)."""

    raw_row: dict[str, Any]
    error_code: QuarantineErrorCode
    error_detail: str
    source_system: str
    load_timestamp: datetime
    reprocessed_flag: bool = False


@dataclass(frozen=True)
class DimClienteRow:
    """Dimensional Model Dim_Cliente row supporting negative Sentinel Keys (-1, -2, -3, -4, -5)."""

    client_sk: int
    client_id: str
    hub_cliente_hk: str
    nombre: str
    email: str | None
    fecha_nacimiento: date | None
    region: str
    fecha_registro: date | None
    preferencia_principal: str
    is_imputed_pref: int
    imputation_method: str
    imputation_confidence: float
    tipo_miembro: str


@dataclass(frozen=True)
class FactVentaRow:
    """Dimensional Model Fact_Ventas row linked to Dim_Cliente (including sentinel SKs)."""

    order_id: str
    client_sk: int
    product_id: str
    tienda_id: str
    fecha_venta: date
    cantidad: int
    precio_unitario: Decimal
    descuento: Decimal
    importe_bruto: Decimal
    importe_neto: Decimal
    client_status: str
    null_reason: str
    anon_client_id: str | None
    had_metric_anomaly: int


@dataclass
class ETLPayload:
    """Aggregated transformed entities ready to be loaded into target repositories."""

    hub_clientes: list[HubCliente] = field(default_factory=list)
    hub_productos: list[HubProducto] = field(default_factory=list)
    hub_proveedores: list[HubProveedor] = field(default_factory=list)
    hub_tiendas: list[HubTienda] = field(default_factory=list)
    hub_ordenes: list[HubOrden] = field(default_factory=list)

    link_producto_proveedor: list[LinkProductoProveedor] = field(default_factory=list)
    link_ventas: list[LinkVenta] = field(default_factory=list)

    sat_cliente_detalle: list[SatClienteDetalle] = field(default_factory=list)
    sat_cliente_preferencias: list[SatClientePreferencia] = field(default_factory=list)
    sat_producto_detalle: list[SatProductoDetalle] = field(default_factory=list)
    sat_proveedor_detalle: list[SatProveedorDetalle] = field(default_factory=list)
    sat_tienda_detalle: list[SatTiendaDetalle] = field(default_factory=list)
    sat_venta_detalle: list[SatVentaDetalle] = field(default_factory=list)
    sat_venta_calidad: list[SatVentaCalidad] = field(default_factory=list)

    quarantine_records: list[QuarantineRecord] = field(default_factory=list)
    dim_clientes: list[DimClienteRow] = field(default_factory=list)
    fact_ventas: list[FactVentaRow] = field(default_factory=list)
    control_metrics: dict[str, Any] = field(default_factory=dict)
