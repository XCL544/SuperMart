-- =============================================================================
-- DATA VAULT 2.0 - SUPERMART (PostgreSQL DDL)
-- Solo estructura (sin inserción de datos; la carga se realiza vía ETL)
-- Estándar de Hash Keys: SHA-256 hexadecimal (CHAR(64))
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS raw_vault;

-- =============================================================================
-- 1. HUBS (Entidades core del negocio y sus Business Keys)
-- =============================================================================

CREATE TABLE raw_vault.hub_cliente (
    hub_cliente_hk  CHAR(64)     PRIMARY KEY,
    customer_id     VARCHAR(50)  NOT NULL UNIQUE,
    load_date       TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    record_source   VARCHAR(100) NOT NULL
);

CREATE TABLE raw_vault.hub_producto (
    hub_producto_hk CHAR(64)     PRIMARY KEY,
    product_id      VARCHAR(50)  NOT NULL UNIQUE,
    load_date       TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    record_source   VARCHAR(100) NOT NULL
);

CREATE TABLE raw_vault.hub_proveedor (
    hub_proveedor_hk CHAR(64)     PRIMARY KEY,
    proveedor_id     VARCHAR(50)  NOT NULL UNIQUE,
    load_date        TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    record_source    VARCHAR(100) NOT NULL
);

CREATE TABLE raw_vault.hub_tienda (
    hub_tienda_hk   CHAR(64)     PRIMARY KEY,
    tienda_id       VARCHAR(50)  NOT NULL UNIQUE,
    load_date       TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    record_source   VARCHAR(100) NOT NULL
);

CREATE TABLE raw_vault.hub_orden (
    hub_orden_hk    CHAR(64)     PRIMARY KEY,
    order_id        VARCHAR(50)  NOT NULL UNIQUE,
    load_date       TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    record_source   VARCHAR(100) NOT NULL
);

-- =============================================================================
-- 2. LINKS (Relaciones y eventos transaccionales entre Hubs)
-- =============================================================================

-- Relación Producto <-> Proveedor (desde productos.xlsx)
CREATE TABLE raw_vault.link_producto_proveedor (
    link_prod_prov_hk CHAR(64)     PRIMARY KEY,
    hub_producto_hk   CHAR(64)     NOT NULL REFERENCES raw_vault.hub_producto(hub_producto_hk),
    hub_proveedor_hk  CHAR(64)     NOT NULL REFERENCES raw_vault.hub_proveedor(hub_proveedor_hk),
    load_date         TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    record_source     VARCHAR(100) NOT NULL,
    CONSTRAINT uq_link_prod_prov UNIQUE (hub_producto_hk, hub_proveedor_hk)
);

-- Relación transaccional de Venta (desde ventas.csv)
CREATE TABLE raw_vault.link_venta (
    link_venta_hk   CHAR(64)     PRIMARY KEY,
    hub_orden_hk    CHAR(64)     NOT NULL REFERENCES raw_vault.hub_orden(hub_orden_hk),
    hub_cliente_hk  CHAR(64)     NOT NULL REFERENCES raw_vault.hub_cliente(hub_cliente_hk),
    hub_producto_hk CHAR(64)     NOT NULL REFERENCES raw_vault.hub_producto(hub_producto_hk),
    hub_tienda_hk   CHAR(64)     NOT NULL REFERENCES raw_vault.hub_tienda(hub_tienda_hk),
    load_date       TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    record_source   VARCHAR(100) NOT NULL,
    CONSTRAINT uq_link_venta UNIQUE (hub_orden_hk, hub_cliente_hk, hub_producto_hk, hub_tienda_hk)
);

-- =============================================================================
-- 3. SATELLITES (Atributos descriptivos e históricos con hash_diff)
-- =============================================================================

-- Atributos principales del cliente (clientes.json)
CREATE TABLE raw_vault.sat_cliente_detalle (
    hub_cliente_hk   CHAR(64)     NOT NULL REFERENCES raw_vault.hub_cliente(hub_cliente_hk),
    load_date        TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    hash_diff        CHAR(64)     NOT NULL,
    nombre           VARCHAR(150),
    email            VARCHAR(150),
    fecha_nacimiento DATE,
    region           VARCHAR(50),
    fecha_registro   DATE,
    record_source    VARCHAR(100) NOT NULL,
    PRIMARY KEY (hub_cliente_hk, load_date)
);

-- Multi-Active Satellite (MAS) para el array de preferencias de clientes.json
CREATE TABLE raw_vault.sat_cliente_preferencias (
    hub_cliente_hk   CHAR(64)     NOT NULL REFERENCES raw_vault.hub_cliente(hub_cliente_hk),
    load_date        TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    preferencia      VARCHAR(50)  NOT NULL,
    hash_diff        CHAR(64)     NOT NULL,
    record_source    VARCHAR(100) NOT NULL,
    PRIMARY KEY (hub_cliente_hk, load_date, preferencia)
);

-- Atributos del producto (productos.xlsx)
CREATE TABLE raw_vault.sat_producto_detalle (
    hub_producto_hk  CHAR(64)       NOT NULL REFERENCES raw_vault.hub_producto(hub_producto_hk),
    load_date        TIMESTAMPTZ    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    hash_diff        CHAR(64)       NOT NULL,
    nombre_producto  VARCHAR(150),
    categoria        VARCHAR(50),
    precio_base      NUMERIC(12, 2),
    stock_minimo     INTEGER,
    record_source    VARCHAR(100)   NOT NULL,
    PRIMARY KEY (hub_producto_hk, load_date)
);

-- Atributos del proveedor (proveedores.xlsx)
CREATE TABLE raw_vault.sat_proveedor_detalle (
    hub_proveedor_hk CHAR(64)     NOT NULL REFERENCES raw_vault.hub_proveedor(hub_proveedor_hk),
    load_date        TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    hash_diff        CHAR(64)     NOT NULL,
    nombre_proveedor VARCHAR(150),
    pais             VARCHAR(80),
    fecha_contrato   DATE,
    record_source    VARCHAR(100) NOT NULL,
    PRIMARY KEY (hub_proveedor_hk, load_date)
);

-- Atributos de la tienda (tiendas.xlsx)
CREATE TABLE raw_vault.sat_tienda_detalle (
    hub_tienda_hk    CHAR(64)     NOT NULL REFERENCES raw_vault.hub_tienda(hub_tienda_hk),
    load_date        TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    hash_diff        CHAR(64)     NOT NULL,
    nombre_tienda    VARCHAR(150),
    region           VARCHAR(50),
    direccion        VARCHAR(250),
    record_source    VARCHAR(100) NOT NULL,
    PRIMARY KEY (hub_tienda_hk, load_date)
);

-- Métricas y detalles de cada venta (ventas.csv)
CREATE TABLE raw_vault.sat_venta_detalle (
    link_venta_hk    CHAR(64)       NOT NULL REFERENCES raw_vault.link_venta(link_venta_hk),
    load_date        TIMESTAMPTZ    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    hash_diff        CHAR(64)       NOT NULL,
    fecha_venta      DATE,
    cantidad         INTEGER,
    precio_unitario  NUMERIC(12, 2),
    descuento        NUMERIC(5, 4),
    record_source    VARCHAR(100)   NOT NULL,
    PRIMARY KEY (link_venta_hk, load_date)
);

-- =============================================================================
-- 4. ÍNDICES DE RENDIMIENTO EN CLAVES FORÁNEAS Y HASH_DIFF
-- =============================================================================

CREATE INDEX idx_link_prod_prov_prod ON raw_vault.link_producto_proveedor (hub_producto_hk);
CREATE INDEX idx_link_prod_prov_prov ON raw_vault.link_producto_proveedor (hub_proveedor_hk);

CREATE INDEX idx_link_venta_orden    ON raw_vault.link_venta (hub_orden_hk);
CREATE INDEX idx_link_venta_cliente  ON raw_vault.link_venta (hub_cliente_hk);
CREATE INDEX idx_link_venta_producto ON raw_vault.link_venta (hub_producto_hk);
CREATE INDEX idx_link_venta_tienda   ON raw_vault.link_venta (hub_tienda_hk);

CREATE INDEX idx_sat_cliente_hd      ON raw_vault.sat_cliente_detalle (hub_cliente_hk, hash_diff);
CREATE INDEX idx_sat_producto_hd     ON raw_vault.sat_producto_detalle (hub_producto_hk, hash_diff);
CREATE INDEX idx_sat_proveedor_hd    ON raw_vault.sat_proveedor_detalle (hub_proveedor_hk, hash_diff);
CREATE INDEX idx_sat_tienda_hd       ON raw_vault.sat_tienda_detalle (hub_tienda_hk, hash_diff);
CREATE INDEX idx_sat_venta_hd        ON raw_vault.sat_venta_detalle (link_venta_hk, hash_diff);