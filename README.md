# SuperMart ETL — Clean Architecture & Classic ETL (Data Vault 2.0 + Data Mart)

Pipeline **ETL (Extract, Transform, Load)** modular construido bajo principios de **Arquitectura Limpia (Clean Architecture)** para el caso de estudio **SuperMart**, cumpliendo con el modelo **Data Vault 2.0** (`data_vault.sql`) y todas las estrategias de gobernanza y tratamiento de nulos especificadas en `Ideas para los nulos.docx`.

---

## 1. Arquitectura Limpia y Estructura Clásica del ETL

El proyecto separa estrictamente las reglas de negocio del acceso a archivos y bases de datos mediante inversión de dependencias (`Ports & Adapters`), manteniendo a la vez las 3 fases clásicas de un ETL:

```text
SuperMart/
├── Fuentes de datos/                         # Fuentes originales (JSON, Excel .xlsx, CSV)
│   ├── clientes.json
│   ├── productos.xlsx
│   ├── proveedores.xlsx
│   ├── tiendas.xlsx
│   └── ventas.csv
├── src/
│   ├── domain/                               # CAPA DE DOMINIO (Sin dependencias externas)
│   │   ├── entities.py                       # Hubs, Links, Satellites, Quarantine, Dim/Fact
│   │   ├── enums.py                          # ClientStatus, NullReason, SentinelMembers (-1..-5), Ghost Keys
│   │   ├── value_objects.py                  # Generador determinista SHA-256 CHAR(64) y ANON_<hash>
│   │   └── ports.py                          # Interfaces abstractas DataExtractorPort y DataLoaderPort
│   ├── application/                          # CAPA DE APLICACIÓN (Casos de Uso)
│   │   └── etl_pipeline.py                   # Orquestador clásico Extract -> Transform -> Load
│   └── infrastructure/                       # CAPA DE INFRAESTRUCTURA (Adaptadores modulares)
│       ├── extractors/                       # FASE 1: EXTRACT (Factory + multi-formato)
│       │   ├── file_extractors.py            # CSV, TSV, JSON, JSONL, Excel (.xlsx), XML, SQLite, Parquet
│       │   └── factory.py                    # Registro dinámico Open/Closed de extractores
│       ├── transformers/                     # FASE 2: TRANSFORM (Limpieza + Variantes A-G de Nulos)
│       │   ├── cleaners.py                   # Normalización de regiones, categorías, países, fechas y monedas
│       │   └── supermart_transformer.py      # Motor de clasificación de nulos, enriquecimiento e imputación
│       └── loaders/                          # FASE 3: LOAD (Persistencia y Reconciliación)
│           ├── sqlite_loader.py              # Carga en Data Warehouse SQLite + Job de Reconciliación Tardía
│           └── postgres_sql_loader.py        # Script SQL para PostgreSQL (data_vault.sql) + Reportes CSV/JSON
├── tests/
│   └── test_etl.py                           # Suite de pruebas unitarias e integración
├── data_vault.sql                            # DDL original PostgreSQL Data Vault 2.0
└── main.py                                   # Punto de entrada CLI del ETL
```

---

## 2. Formatos de Extracción Soportados (Actuales y Futuros)

A través de `ExtractorFactory`, el ETL soporta de forma nativa y sin requerir librerías pesadas:

1. **CSV / TSV / Texto delimitado (`.csv`, `.tsv`, `.txt`)**: Detección automática de delimitador (`,`, `;`, `\t`, `|`).
2. **Excel OpenXML (`.xlsx`)**: Lector nativo XML/ZIP sin depender de instalaciones externas para leer hojas compartidas (`sharedStrings.xml` y `sheet1.xml`).
3. **JSON y JSON Lines (`.json`, `.jsonl`, `.ndjson`)**: Soporta arreglos JSON, objetos envueltos (`{"data": [...]}`) y streaming por líneas.
4. **XML (`.xml`)** *(Formato adicional futuro)*: Para integraciones B2B o ERPs legados de proveedores.
5. **SQLite (`.db`, `.sqlite`, `.sqlite3`)** *(Formato adicional futuro)*: Extracción directa desde bases de datos operacionales locales de cajas POS (`archivo.db::tabla`).
6. **Apache Parquet (`.parquet`, `.pq`)** *(Formato adicional futuro)*: Preparado para Data Lakes analíticos.

Para registrar un nuevo formato en el futuro basta con implementar `DataExtractorPort` y llamar a `factory.register(NuevoExtractor())`.

---

## 3. Tratamiento de Nulos Implementado (`Ideas para los nulos.docx`)

El motor `SuperMartTransformer` implementa el flujo híbrido completo recomendado en el documento:

* **Variante A (Miembros Centinela en Dimensión y Ghost Records en Data Vault)**:
  * En `dim_cliente` se insertan los miembros especiales con claves subrogadas negativas:
    * `client_sk = -1` (`UNKNOWN` — Cliente no identificado) -> Ghost Hash Key `0000...0000` (64 ceros)
    * `client_sk = -2` (`ANON_WALKIN` — Cliente anónimo de tienda) -> Ghost Hash Key `1111...1111`
    * `client_sk = -3` (`ANON_PRIVACY` — Cliente anonimizado por privacidad) -> Ghost Hash Key `2222...2222`
    * `client_sk = -4` (`UNKNOWN_BROKEN_FK` — Cliente con FK rota) -> Ghost Hash Key `3333...3333`
    * `client_sk = -5` (`PENDING_MATCH` — Cliente pendiente de carga tardía) -> Ghost Hash Key `4444...4444`
* **Variante B (Clave anónima a nivel de transacción)**:
  * Para cada venta sin cliente identificado se genera `anon_client_id = 'ANON_' + SHA256(tienda_id || pos_id || order_id || fecha_venta)[:16]`, preservando la trazabilidad técnica sin inventar una identidad real.
* **Variante C (Reglas deterministas de enriquecimiento)**:
  * Antes de declarar un cliente como anónimo o desconocido, el ETL intenta recuperar la identidad mediante coincidencia exacta de `email` o `loyalty_card_id`, y clasifica según el canal (`ANON_WALKIN` en tienda física vs `UNKNOWN_MISSING`).
* **Variante D (Placeholder para carga tardía y Job de Reconciliación)**:
  * `SqliteWarehouseLoader.reconcile_late_arriving_clients()` permite reprocesar ventas pendientes o con FK rota cuando el cliente llega posteriormente, insertando el nuevo `Link_Venta` y `Sat_Venta_Calidad` en Data Vault sin sobrescribir la historia.
* **Variante E (Cuarentena de registros — `stg_ventas_rechazadas`)**:
  * Captura todas las filas con errores de FK, formato inválido o anomalías de captura en métricas (como las 26 ventas con cantidades negativas y las 33 ventas con descuentos fuera de `[0, 1]` presentes en `ventas.csv`).
* **Variante F (Imputación estadística solo para atributos analíticos)**:
  * Jamás se imputa `customer_id` con estadística. Para los **33 clientes** en `clientes.json` con `preferencias: []`, el Raw Vault (`sat_cliente_preferencias`) se mantiene intacto sin inventar hechos, mientras que en el modelo analítico (`dim_cliente`) se imputa la preferencia principal usando la **moda regional (`MODE_BY_REGION`)** junto con las banderas obligatorias: `is_imputed_pref = 1`, `imputation_method = 'MODE_BY_REGION'` e `imputation_confidence`.
* **Variante G (Pseudonimización / Privacidad)**:
  * Soporte para registros marcados por privacidad (`ANON_PRIVACY`), redirigiendo al miembro centinela `-3` sin almacenar PII.

---

## 4. Ejecución y Pruebas

### Ejecutar el Pipeline ETL completo
```bash
python main.py
```

Esto genera en la carpeta `output/`:
* `supermart_warehouse.db`: Base de datos SQLite con todas las tablas de Data Vault 2.0 (`hub_*`, `link_*`, `sat_*`, `sat_venta_calidad`), cuarentena (`stg_ventas_rechazadas`) y Data Mart (`dim_cliente`, `fact_ventas`).
* `postgres_data_vault_load.sql`: Script SQL transaccional compatible con PostgreSQL y `data_vault.sql`.
* `control_metrics_report.json`: Reporte de métricas de control de calidad y nulos (Sección 5 del documento).
* `stg_ventas_rechazadas.csv`, `dim_cliente.csv` y `fact_ventas.csv`.

### Ejecutar la Suite de Pruebas
```bash
python -m unittest discover -s tests -v
```
