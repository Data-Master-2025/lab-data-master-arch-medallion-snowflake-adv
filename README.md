![logo_ironhack_blue 7](https://user-images.githubusercontent.com/23629340/40541063-a07a0a8a-601a-11e8-91b5-2f13e4e6b441.png)

# Lab Avanzado | Arquitectura Medallion Avanzada con Data Quality y Observabilidad para SEAT

## Objetivo

Implementar una arquitectura Medallion completa y robusta para el servicio postventa de SEAT, incluyendo data quality, validaciones avanzadas, observabilidad, y automatización. Este lab requiere conocimientos sólidos de arquitectura de datos y capacidad de diseñar sistemas escalables.

## Requisitos

* Conocimientos previos: Arquitectura Medallion básica, ETL, conceptos de data quality.

## Entrega

- Prepara todos los archivos solicitados en la sección "Entregables"
- Sube tu solución al campus en el campo de entrega correspondiente

## 📊 Escenario SEAT

Eres el arquitecto de datos responsable de diseñar e implementar la arquitectura Medallion completa para el servicio postventa de SEAT. El sistema debe:

- **Procesar datos de múltiples fuentes**: Talleres, vehículos, satisfacción
- **Garantizar calidad**: Validaciones automáticas y reglas de negocio
- **Mantener trazabilidad**: Auditoría completa de datos
- **Optimizar para análisis**: Capa Gold eficiente
- **Proporcionar observabilidad**: Métricas y monitoreo

## 🥉 Desafío 1 – Capa Bronze Avanzada

### 1.1 Estructura Bronze Multi-Fuente

Implementa una capa Bronze que capture datos de múltiples fuentes con metadatos completos:

```sql
CREATE DATABASE IF NOT EXISTS DEV_BRONZE_DB;
USE DATABASE DEV_BRONZE_DB;

-- Schema para datos de talleres
CREATE SCHEMA IF NOT EXISTS B_WORKSHOP_SYSTEM;
USE SCHEMA B_WORKSHOP_SYSTEM;

CREATE OR REPLACE TABLE TB_VISITS_RAW (
    RAW_DATA VARIANT,  -- JSON completo preservado
    VISIT_ID STRING,
    VEHICLE_ID STRING,
    WORKSHOP_ID STRING,
    VISIT_DATE STRING,
    SERVICE_TYPE STRING,
    COST STRING,
    PARTS_JSON VARIANT,
    INGESTION_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    SOURCE_SYSTEM VARCHAR(50) DEFAULT 'WORKSHOP_CSV',
    FILE_NAME VARCHAR(500),
    BATCH_ID VARCHAR(100),
    CHECKSUM VARCHAR(64),
    ROW_NUMBER NUMBER
)
CLUSTER BY (DATE(INGESTION_TIMESTAMP), SOURCE_SYSTEM)
COMMENT = 'Raw data de visitas a talleres - Bronze layer con metadatos completos';

-- Schema para datos de vehículos
CREATE SCHEMA IF NOT EXISTS B_VEHICLE_SYSTEM;
USE SCHEMA B_VEHICLE_SYSTEM;

CREATE OR REPLACE TABLE TB_VEHICLES_RAW (
    RAW_DATA VARIANT,
    VEHICLE_ID STRING,
    MODEL STRING,
    FUEL_TYPE STRING,
    REGISTRATION_DATE STRING,
    CURRENT_KM STRING,
    CUSTOMER_ID STRING,
    INGESTION_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    SOURCE_SYSTEM VARCHAR(50) DEFAULT 'VEHICLE_API',
    API_ENDPOINT VARCHAR(500),
    BATCH_ID VARCHAR(100)
)
CLUSTER BY (DATE(INGESTION_TIMESTAMP))
COMMENT = 'Raw data de vehículos desde API - Bronze layer';

-- Tabla de control de ingestión
CREATE SCHEMA IF NOT EXISTS B_METADATA;
USE SCHEMA B_METADATA;

CREATE OR REPLACE TABLE TB_INGESTION_LOG (
    INGESTION_ID VARCHAR(100) DEFAULT UUID_STRING(),
    SOURCE_SYSTEM VARCHAR(50) NOT NULL,
    FILE_NAME VARCHAR(500),
    BATCH_ID VARCHAR(100) NOT NULL,
    INGESTION_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    ROWS_INGESTED NUMBER DEFAULT 0,
    FILE_SIZE_BYTES NUMBER,
    CHECKSUM VARCHAR(64),
    STATUS VARCHAR(20) DEFAULT 'SUCCESS',
    ERROR_MESSAGE VARCHAR(1000),
    EXECUTION_TIME_MS NUMBER
)
CLUSTER BY (INGESTION_TIMESTAMP, SOURCE_SYSTEM)
COMMENT = 'Log de todas las ingestas en Bronze';
```

> ✅ **Entregable**: `01-bronze-advanced.sql` con estructura Bronze completa.

## 🥈 Desafío 2 – Capa Silver con Data Quality

### 2.1 Framework de Data Quality

Implementa un sistema de data quality configurable:

```sql
CREATE DATABASE IF NOT EXISTS DEV_SILVER_DB;
USE DATABASE DEV_SILVER_DB;

CREATE SCHEMA IF NOT EXISTS S_METADATA;
USE SCHEMA S_METADATA;

-- Tabla de reglas de calidad
CREATE OR REPLACE TABLE TB_DATA_QUALITY_RULES (
    RULE_ID VARCHAR(100) PRIMARY KEY,
    RULE_NAME VARCHAR(200) NOT NULL,
    RULE_TYPE VARCHAR(50) NOT NULL,  -- 'COLUMN', 'ROW', 'SET', 'CUSTOM'
    TABLE_NAME VARCHAR(200) NOT NULL,
    COLUMN_NAME VARCHAR(200),
    VALIDATION_SQL VARCHAR(10000) NOT NULL,
    ERROR_MESSAGE VARCHAR(500),
    SEVERITY VARCHAR(20) DEFAULT 'ERROR',  -- 'ERROR', 'WARNING', 'INFO'
    IS_ACTIVE BOOLEAN DEFAULT TRUE,
    AUD_TST_CREATE TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Reglas de validación de calidad de datos';

-- Insertar reglas específicas de SEAT
INSERT INTO TB_DATA_QUALITY_RULES VALUES
('DQ_SEAT_001', 'Kilometraje no puede disminuir', 'ROW', 
 'TB_SERVICE_VISIT', NULL,
 'SELECT V1.ID_VEHICLE FROM S_SERVICE.TB_SERVICE_VISIT V1 JOIN S_SERVICE.TB_SERVICE_VISIT V2 ON V1.ID_VEHICLE = V2.ID_VEHICLE WHERE V1.DTE_VISIT < V2.DTE_VISIT AND V1.QTY_KM_VEHICLE > V2.QTY_KM_VEHICLE',
 'Kilometraje disminuyó entre visitas', 'ERROR', TRUE),

('DQ_SEAT_002', 'Coste debe ser positivo', 'COLUMN',
 'TB_SERVICE_VISIT', 'AMT_TOTAL_COST',
 'SELECT COUNT(*) FROM S_SERVICE.TB_SERVICE_VISIT WHERE AMT_TOTAL_COST <= 0 OR AMT_TOTAL_COST IS NULL',
 'Coste debe ser un número positivo', 'ERROR', TRUE),

('DQ_SEAT_003', 'Satisfacción entre 1 y 5', 'COLUMN',
 'TB_SERVICE_VISIT', 'RAT_SATISFACTION',
 'SELECT COUNT(*) FROM S_SERVICE.TB_SERVICE_VISIT WHERE RAT_SATISFACTION NOT BETWEEN 1 AND 5',
 'Satisfacción debe estar entre 1 y 5', 'ERROR', TRUE);

-- Tabla de resultados de validación
CREATE OR REPLACE TABLE TB_DATA_QUALITY_RESULTS (
    VALIDATION_ID VARCHAR(100) DEFAULT UUID_STRING(),
    RULE_ID VARCHAR(100) NOT NULL,
    BATCH_ID VARCHAR(100) NOT NULL,
    VALIDATION_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    STATUS VARCHAR(20) NOT NULL,  -- 'PASS', 'FAIL', 'WARNING'
    FAILED_ROWS NUMBER DEFAULT 0,
    ERROR_MESSAGE VARCHAR(1000),
    SAMPLE_FAILED_DATA VARIANT,
    EXECUTION_TIME_MS NUMBER
)
CLUSTER BY (VALIDATION_TIMESTAMP, BATCH_ID)
COMMENT = 'Resultados de ejecución de reglas de calidad';
```

### 2.2 Transformación Silver con Validaciones

```sql
CREATE SCHEMA IF NOT EXISTS S_SERVICE;
USE SCHEMA S_SERVICE;

CREATE OR REPLACE TABLE TB_SERVICE_VISIT AS
SELECT
    TRY_TO_NUMBER(V.VISIT_ID) AS ID_VISIT,
    TRY_TO_NUMBER(V.VEHICLE_ID) AS ID_VEHICLE,
    TRY_TO_NUMBER(V.WORKSHOP_ID) AS ID_WORKSHOP,
    TRY_TO_DATE(V.VISIT_DATE, 'YYYY-MM-DD') AS DTE_VISIT,
    UPPER(TRIM(V.SERVICE_TYPE)) AS CAT_SERVICE_TYPE,
    TRY_TO_NUMBER(V.COST) AS AMT_TOTAL_COST,
    TRY_TO_NUMBER(V.KM_READING) AS QTY_KM_VEHICLE,
    V.PARTS_JSON AS JSON_PARTS_USED,
    V.INGESTION_TIMESTAMP AS AUD_TST_BRONZE_LOAD,
    CURRENT_TIMESTAMP() AS AUD_TST_SILVER_LOAD,
    V.BATCH_ID AS AUD_BATCH_ID
FROM DEV_BRONZE_DB.B_WORKSHOP_SYSTEM.TB_VISITS_RAW V
WHERE 
    TRY_TO_NUMBER(V.VISIT_ID) IS NOT NULL
    AND TRY_TO_NUMBER(V.VEHICLE_ID) IS NOT NULL
    AND TRY_TO_DATE(V.VISIT_DATE, 'YYYY-MM-DD') IS NOT NULL
    AND TRY_TO_NUMBER(V.COST) > 0
    AND TRY_TO_DATE(V.VISIT_DATE, 'YYYY-MM-DD') <= CURRENT_DATE();  -- No fechas futuras
```

> ✅ **Entregable**: `02-silver-with-dq.sql` con framework de calidad y transformación.

## 🥇 Desafío 3 – Capa Gold Analítica

### 3.1 Agregaciones para Análisis

Crea vistas Gold optimizadas para análisis de negocio:

```sql
CREATE DATABASE IF NOT EXISTS DEV_GOLD_DB;
USE DATABASE DEV_GOLD_DB;

CREATE SCHEMA IF NOT EXISTS G_SERVICE;
USE SCHEMA G_SERVICE;

-- Vista agregada: Resumen de servicio por modelo y mes
CREATE OR REPLACE VIEW V_SERVICE_BY_MODEL_MONTH AS
SELECT
    DATE_TRUNC('MONTH', V.DTE_VISIT) AS ORDER_MONTH,
    VE.CAT_MODEL,
    VE.TYP_FUEL_TYPE,
    COUNT(DISTINCT V.ID_VISIT) AS QTY_VISITS,
    COUNT(DISTINCT V.ID_VEHICLE) AS QTY_UNIQUE_VEHICLES,
    SUM(V.AMT_TOTAL_COST) AS AMT_TOTAL_REVENUE,
    AVG(V.AMT_TOTAL_COST) AS AMT_AVG_COST_PER_VISIT,
    AVG(V.RAT_SATISFACTION) AS AVG_SATISFACTION,
    SUM(CASE WHEN V.FLG_RECOMMENDATION = TRUE THEN 1 ELSE 0 END) * 100.0 / 
        NULLIF(COUNT(CASE WHEN V.FLG_RECOMMENDATION IS NOT NULL THEN 1 END), 0) AS RECOMMENDATION_RATE_PCT
FROM DEV_SILVER_DB.S_SERVICE.TB_SERVICE_VISIT V
LEFT JOIN DEV_SILVER_DB.S_VEHICLE.TB_VEHICLE VE ON V.ID_VEHICLE = VE.ID_VEHICLE
WHERE V.DTE_VISIT >= DATEADD(YEAR, -2, CURRENT_DATE())
GROUP BY DATE_TRUNC('MONTH', V.DTE_VISIT), VE.CAT_MODEL, VE.TYP_FUEL_TYPE
ORDER BY ORDER_MONTH DESC, VE.CAT_MODEL;

-- Vista: Performance de talleres
CREATE OR REPLACE VIEW V_WORKSHOP_PERFORMANCE AS
SELECT
    W.ID_WORKSHOP,
    W.NAM_CITY,
    COUNT(DISTINCT V.ID_VISIT) AS QTY_VISITS,
    COUNT(DISTINCT V.ID_VEHICLE) AS QTY_UNIQUE_VEHICLES,
    AVG(V.AMT_TOTAL_COST) AS AVG_COST,
    SUM(V.AMT_TOTAL_COST) AS TOTAL_REVENUE,
    AVG(V.RAT_SATISFACTION) AS AVG_SATISFACTION,
    SUM(CASE WHEN V.FLG_RECOMMENDATION = TRUE THEN 1 ELSE 0 END) * 100.0 / 
        NULLIF(COUNT(CASE WHEN V.FLG_RECOMMENDATION IS NOT NULL THEN 1 END), 0) AS RECOMMENDATION_RATE_PCT
FROM DEV_SILVER_DB.S_SERVICE.TB_SERVICE_VISIT V
JOIN DEV_SILVER_DB.S_WORKSHOP.TB_WORKSHOP W ON V.ID_WORKSHOP = W.ID_WORKSHOP
GROUP BY W.ID_WORKSHOP, W.NAM_CITY;
```

> ✅ **Entregable**: `03-gold-analytical.sql` con vistas Gold analíticas.

## 📊 Desafío 4 – Observabilidad y Métricas

### 4.1 Dashboard de Métricas

Crea vistas que proporcionen observabilidad completa:

```sql
CREATE SCHEMA IF NOT EXISTS G_METADATA;
USE SCHEMA G_METADATA;

-- Vista de salud del pipeline
CREATE OR REPLACE VIEW V_PIPELINE_HEALTH AS
SELECT
    DATE(INGESTION_TIMESTAMP) AS INGESTION_DATE,
    SOURCE_SYSTEM,
    COUNT(*) AS NUM_BATCHES,
    SUM(CASE WHEN STATUS = 'SUCCESS' THEN 1 ELSE 0 END) AS SUCCESSFUL_BATCHES,
    SUM(CASE WHEN STATUS = 'FAILED' THEN 1 ELSE 0 END) AS FAILED_BATCHES,
    SUM(ROWS_INGESTED) AS TOTAL_ROWS_INGESTED,
    AVG(EXECUTION_TIME_MS) AS AVG_EXECUTION_TIME_MS,
    MAX(EXECUTION_TIME_MS) AS MAX_EXECUTION_TIME_MS
FROM DEV_BRONZE_DB.B_METADATA.TB_INGESTION_LOG
WHERE INGESTION_TIMESTAMP >= DATEADD(DAY, -30, CURRENT_DATE())
GROUP BY DATE(INGESTION_TIMESTAMP), SOURCE_SYSTEM
ORDER BY INGESTION_DATE DESC, SOURCE_SYSTEM;

-- Vista de calidad de datos
CREATE OR REPLACE VIEW V_DATA_QUALITY_SUMMARY AS
SELECT
    DATE(VALIDATION_TIMESTAMP) AS VALIDATION_DATE,
    BATCH_ID,
    COUNT(*) AS TOTAL_RULES,
    SUM(CASE WHEN STATUS = 'PASS' THEN 1 ELSE 0 END) AS PASSED,
    SUM(CASE WHEN STATUS = 'FAIL' THEN 1 ELSE 0 END) AS FAILED,
    SUM(FAILED_ROWS) AS TOTAL_FAILED_ROWS,
    ROUND(SUM(CASE WHEN STATUS = 'PASS' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS PASS_RATE_PCT
FROM DEV_SILVER_DB.S_METADATA.TB_DATA_QUALITY_RESULTS
GROUP BY DATE(VALIDATION_TIMESTAMP), BATCH_ID
ORDER BY VALIDATION_DATE DESC, BATCH_ID DESC;
```

> ✅ **Entregable**: `04-observability.sql` con vistas de observabilidad.

## 🔄 Desafío 5 – Documentación y Diagramas

### 5.1 Documentar la Arquitectura

Crea documentación completa que incluya:

1. Diagrama de flujo Bronze → Silver → Gold
2. Descripción de cada capa
3. Reglas de transformación aplicadas
4. Métricas de calidad definidas
5. Estrategia de observabilidad

> ✅ **Entregable**: `05-architecture-documentation.md` con documentación completa.

## Entregables

Asegúrate de incluir los siguientes archivos en tu entrega:

* `01-bronze-advanced.sql` – Estructura Bronze avanzada con metadatos
* `02-silver-with-dq.sql` – Capa Silver con framework de data quality
* `03-gold-analytical.sql` – Vistas Gold analíticas
* `04-observability.sql` – Sistema de observabilidad y métricas
* `05-architecture-documentation.md` – Documentación completa de la arquitectura
* `architecture-diagram.png` – Diagrama visual de la arquitectura Medallion
* `lab-notes.md` – Documento que incluya:
  * Decisiones de diseño en cada capa
  * Reglas de calidad implementadas y su justificación
  * Estrategia de observabilidad
  * Recomendaciones para producción

## 🎉 Conclusión

Has implementado una arquitectura Medallion completa y robusta para el servicio postventa de SEAT, con data quality, observabilidad y optimización para análisis. Esta arquitectura está lista para escalar y soportar análisis de negocio complejos.

¡Excelente trabajo!

