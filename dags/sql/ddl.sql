-- DDL del proyecto: capas raw, staging, dw y mart, más auditoría.
-- Se puede ejecutar varias veces sin efectos adicionales.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS audit;

-- ===================================================================== AUDITORÍA
CREATE TABLE IF NOT EXISTS audit.etl_audit (
    id_audit         BIGSERIAL PRIMARY KEY,
    dag_id           TEXT NOT NULL,
    run_id           TEXT NOT NULL,
    task_id          TEXT NOT NULL,
    intento          INTEGER,
    fuente           TEXT,
    capa             TEXT,
    filas_leidas     BIGINT,
    filas_cargadas   BIGINT,
    filas_rechazadas BIGINT,
    pct_nulos        NUMERIC(6, 2),
    inicio           TIMESTAMPTZ NOT NULL DEFAULT now(),
    fin              TIMESTAMPTZ,
    duracion_s       NUMERIC(12, 2),
    estado           TEXT NOT NULL,  -- success | omitida | error_intento | failed
    mensaje          TEXT
);
CREATE INDEX IF NOT EXISTS ix_etl_audit_run ON audit.etl_audit (dag_id, run_id);

-- ===================================================================== RAW
-- Respuesta de la API tal como llega, con fecha y hora de extracción.
CREATE TABLE IF NOT EXISTS raw.cne_respuesta (
    id_respuesta     BIGSERIAL PRIMARY KEY,
    run_id           TEXT NOT NULL,
    id_fuente        TEXT NOT NULL,
    url              TEXT NOT NULL,
    payload          JSONB NOT NULL,
    filas            INTEGER NOT NULL,
    fecha_extraccion TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (run_id, id_fuente, url)
);
CREATE INDEX IF NOT EXISTS ix_cne_respuesta_fuente ON raw.cne_respuesta (id_fuente, fecha_extraccion);

-- ===================================================================== STAGING
CREATE TABLE IF NOT EXISTS staging.cne_region (
    id_region SMALLINT PRIMARY KEY,
    nombre    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.cne_estacion_precio (
    fecha_snapshot      DATE NOT NULL,
    codigo_estacion     TEXT NOT NULL,
    marca               TEXT NOT NULL,
    id_region           SMALLINT NOT NULL,
    comuna              TEXT,
    combustible         TEXT NOT NULL,
    tipo_atencion       TEXT,
    unidad              TEXT,
    precio              NUMERIC(12, 3) NOT NULL,
    fecha_actualizacion DATE,
    PRIMARY KEY (fecha_snapshot, codigo_estacion, combustible)
);

CREATE TABLE IF NOT EXISTS staging.cne_generacion (
    anio           SMALLINT NOT NULL,
    mes            SMALLINT NOT NULL,
    central        TEXT,
    tecnologia     TEXT NOT NULL,
    clasificacion  TEXT NOT NULL,
    sistema        TEXT NOT NULL,
    id_region      SMALLINT NOT NULL,
    generacion_kwh NUMERIC(18, 2)
);

CREATE TABLE IF NOT EXISTS staging.cne_capacidad (
    central         TEXT,
    cod_unidad      TEXT,
    sistema         TEXT,
    id_region       SMALLINT NOT NULL,
    tecnologia      TEXT NOT NULL,
    clasificacion   TEXT NOT NULL,
    anio_servicio   SMALLINT NOT NULL,
    potencia_neta_mw NUMERIC(12, 4) NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.cne_venta (
    anio       SMALLINT NOT NULL,
    mes        SMALLINT NOT NULL,
    id_region  SMALLINT NOT NULL,
    producto   TEXT NOT NULL,
    volumen_m3 NUMERIC(16, 4)
);

CREATE TABLE IF NOT EXISTS staging.cne_comercio (
    flujo       CHAR(1) NOT NULL CHECK (flujo IN ('I', 'E')),
    anio        SMALLINT NOT NULL,
    mes         SMALLINT NOT NULL,
    producto    TEXT NOT NULL,
    cantidad_kn NUMERIC(20, 2),
    cif         NUMERIC(20, 2)
);

CREATE TABLE IF NOT EXISTS staging.cne_pib_regional (
    anio      SMALLINT NOT NULL,
    id_region SMALLINT NOT NULL,
    pib_ega   NUMERIC(16, 6)
);

-- ===================================================================== DW: DIMENSIONES
CREATE TABLE IF NOT EXISTS dw.dim_tiempo (
    id_tiempo INTEGER PRIMARY KEY,      -- AAAAMMDD
    fecha     DATE NOT NULL UNIQUE,
    anio      SMALLINT NOT NULL,
    semestre  SMALLINT NOT NULL,
    trimestre SMALLINT NOT NULL,
    mes       SMALLINT NOT NULL,
    dia       SMALLINT NOT NULL
);
INSERT INTO dw.dim_tiempo (id_tiempo, fecha, anio, semestre, trimestre, mes, dia)
SELECT to_char(d, 'YYYYMMDD')::INTEGER, d::DATE, EXTRACT(YEAR FROM d)::SMALLINT,
       CASE WHEN EXTRACT(MONTH FROM d) <= 6 THEN 1 ELSE 2 END,
       EXTRACT(QUARTER FROM d)::SMALLINT, EXTRACT(MONTH FROM d)::SMALLINT, EXTRACT(DAY FROM d)::SMALLINT
FROM generate_series(DATE '1900-01-01', DATE '2035-12-31', INTERVAL '1 day') AS d
ON CONFLICT (id_tiempo) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_region (
    id_region SMALLINT PRIMARY KEY,
    nombre    TEXT NOT NULL
);
INSERT INTO dw.dim_region (id_region, nombre) VALUES (0, 'Sin región')
ON CONFLICT (id_region) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_combustible (
    id_combustible SERIAL PRIMARY KEY,
    codigo         TEXT NOT NULL UNIQUE,
    tipo_atencion  TEXT,
    unidad         TEXT
);

CREATE TABLE IF NOT EXISTS dw.dim_distribuidor (
    id_distribuidor SERIAL PRIMARY KEY,
    marca           TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dw.dim_tecnologia (
    id_tecnologia SERIAL PRIMARY KEY,
    tecnologia    TEXT NOT NULL,
    clasificacion TEXT NOT NULL,
    es_renovable  BOOLEAN NOT NULL,
    UNIQUE (tecnologia, clasificacion)
);

CREATE TABLE IF NOT EXISTS dw.dim_producto (
    id_producto SERIAL PRIMARY KEY,
    producto    TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dw.dim_banco (
    id_banco CHAR(3) PRIMARY KEY,
    nombre   TEXT NOT NULL
);

-- ===================================================================== DW: HECHOS
CREATE TABLE IF NOT EXISTS dw.fact_precio_combustible (
    id_tiempo           INTEGER NOT NULL REFERENCES dw.dim_tiempo,
    codigo_estacion     TEXT NOT NULL,
    id_combustible      INTEGER NOT NULL REFERENCES dw.dim_combustible,
    id_region           SMALLINT NOT NULL REFERENCES dw.dim_region,
    id_distribuidor     INTEGER NOT NULL REFERENCES dw.dim_distribuidor,
    precio              NUMERIC(12, 3) NOT NULL,
    fecha_actualizacion DATE,
    PRIMARY KEY (id_tiempo, codigo_estacion, id_combustible)
);

CREATE TABLE IF NOT EXISTS dw.fact_generacion (
    id_tiempo      INTEGER NOT NULL REFERENCES dw.dim_tiempo,
    id_tecnologia  INTEGER NOT NULL REFERENCES dw.dim_tecnologia,
    id_region      SMALLINT NOT NULL REFERENCES dw.dim_region,
    sistema        TEXT NOT NULL,
    generacion_kwh NUMERIC(18, 2),
    PRIMARY KEY (id_tiempo, id_tecnologia, id_region, sistema)
);

CREATE TABLE IF NOT EXISTS dw.fact_capacidad (
    id_tiempo        INTEGER NOT NULL REFERENCES dw.dim_tiempo,  -- 31-dic del año de servicio
    id_tecnologia    INTEGER NOT NULL REFERENCES dw.dim_tecnologia,
    id_region        SMALLINT NOT NULL REFERENCES dw.dim_region,
    potencia_neta_mw NUMERIC(14, 4) NOT NULL,
    unidades         INTEGER NOT NULL,
    PRIMARY KEY (id_tiempo, id_tecnologia, id_region)
);

CREATE TABLE IF NOT EXISTS dw.fact_venta_combustible (
    id_tiempo   INTEGER NOT NULL REFERENCES dw.dim_tiempo,
    id_region   SMALLINT NOT NULL REFERENCES dw.dim_region,
    id_producto INTEGER NOT NULL REFERENCES dw.dim_producto,
    volumen_m3  NUMERIC(18, 4),
    PRIMARY KEY (id_tiempo, id_region, id_producto)
);

CREATE TABLE IF NOT EXISTS dw.fact_comercio_exterior (
    id_tiempo   INTEGER NOT NULL REFERENCES dw.dim_tiempo,
    flujo       CHAR(1) NOT NULL CHECK (flujo IN ('I', 'E')),
    id_producto INTEGER NOT NULL REFERENCES dw.dim_producto,
    cantidad_kn NUMERIC(22, 2),
    cif         NUMERIC(22, 2),
    PRIMARY KEY (id_tiempo, flujo, id_producto)
);

CREATE TABLE IF NOT EXISTS dw.fact_pib_regional (
    id_tiempo INTEGER NOT NULL REFERENCES dw.dim_tiempo,
    id_region SMALLINT NOT NULL REFERENCES dw.dim_region,
    pib_ega   NUMERIC(16, 6),
    PRIMARY KEY (id_tiempo, id_region)
);

CREATE TABLE IF NOT EXISTS dw.fact_finanzas_banco (
    id_tiempo  INTEGER NOT NULL REFERENCES dw.dim_tiempo,  -- 31-dic del año
    id_banco   CHAR(3) NOT NULL REFERENCES dw.dim_banco,
    activos    NUMERIC(20, 2),
    pasivos    NUMERIC(20, 2),
    patrimonio NUMERIC(20, 2),
    utilidad   NUMERIC(20, 2),
    PRIMARY KEY (id_tiempo, id_banco)
);

-- ===================================================================== MART
CREATE TABLE IF NOT EXISTS mart.kpi_definicion (
    indicador      TEXT PRIMARY KEY,
    objetivo       TEXT NOT NULL,
    formula        TEXT NOT NULL,
    fuente         TEXT NOT NULL,
    periodicidad   TEXT NOT NULL,
    unidad         TEXT NOT NULL,
    mayor_es_mejor BOOLEAN NOT NULL,
    umbral_verde   NUMERIC NOT NULL,
    umbral_rojo    NUMERIC NOT NULL
);
INSERT INTO mart.kpi_definicion VALUES
 ('ROA', 'Comparar la eficiencia con que cada banco usa sus activos', 'Utilidad / Activos × 100',
  'CMF: resultados y balances', 'Anual', '%', TRUE, 1, 0.5),
 ('ROE', 'Medir el retorno para los accionistas por cada peso de capital', 'Utilidad / Patrimonio × 100',
  'CMF: resultados y balances', 'Anual', '%', TRUE, 12, 8),
 ('APALANCAMIENTO', 'Vigilar la solvencia: deuda por cada peso de capital propio', 'Pasivos / Patrimonio',
  'CMF: balances', 'Anual', 'veces', FALSE, 11, 14),
 ('PCT_ERNC_CAPACIDAD', 'Seguir la transición del parque eléctrico hacia energías renovables no convencionales',
  'MW ERNC acumulados / MW totales acumulados × 100', 'CNE: capacidad instalada', 'Anual', '%', TRUE, 50, 30),
 ('COBERTURA_EXPORTADORA', 'Dimensionar la dependencia del comercio exterior de combustibles',
  'Exportaciones (KN) / Importaciones (KN) × 100', 'CNE: importación y exportación', 'Anual', '%', TRUE, 5, 2),
 ('CV_PRECIO_COMBUSTIBLE', 'Detectar dispersión de precios entre estaciones para apoyar la decisión de compra',
  'Desviación estándar del precio / Promedio × 100, por combustible', 'CNE: estaciones', 'Diaria', '%', FALSE, 5, 10)
ON CONFLICT (indicador) DO UPDATE SET
  objetivo = EXCLUDED.objetivo, formula = EXCLUDED.formula, fuente = EXCLUDED.fuente,
  periodicidad = EXCLUDED.periodicidad, unidad = EXCLUDED.unidad, mayor_es_mejor = EXCLUDED.mayor_es_mejor,
  umbral_verde = EXCLUDED.umbral_verde, umbral_rojo = EXCLUDED.umbral_rojo;

CREATE TABLE IF NOT EXISTS mart.kpi_anual (
    indicador       TEXT NOT NULL REFERENCES mart.kpi_definicion,
    institucion     TEXT NOT NULL,
    anio            SMALLINT NOT NULL,
    valor           NUMERIC(14, 4),
    variacion_anual NUMERIC(14, 4),
    semaforo        TEXT NOT NULL,
    fecha_calculo   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (indicador, institucion, anio)
);

CREATE TABLE IF NOT EXISTS mart.kpi_precio_combustible (
    fecha           DATE NOT NULL,
    codigo          TEXT NOT NULL,
    unidad          TEXT,
    region          TEXT NOT NULL,
    n_estaciones    INTEGER NOT NULL,
    precio_promedio NUMERIC(12, 2),
    precio_mediana  NUMERIC(12, 2),
    precio_min      NUMERIC(12, 2),
    precio_max      NUMERIC(12, 2),
    cv_pct          NUMERIC(8, 2),
    brecha_pct      NUMERIC(8, 2),
    semaforo        TEXT NOT NULL,
    PRIMARY KEY (fecha, codigo, region)
);

CREATE TABLE IF NOT EXISTS mart.participacion_distribuidor (
    fecha             DATE NOT NULL,
    marca             TEXT NOT NULL,
    n_estaciones      INTEGER NOT NULL,
    participacion_pct NUMERIC(6, 2) NOT NULL,
    hhi_mercado       NUMERIC(10, 2) NOT NULL,
    PRIMARY KEY (fecha, marca)
);

CREATE TABLE IF NOT EXISTS mart.relacion_cne_cmf (
    institucion   TEXT NOT NULL,
    indicador_cmf TEXT NOT NULL,
    indicador_cne TEXT NOT NULL,
    tipo          TEXT NOT NULL,
    n             INTEGER NOT NULL,
    anio_desde    SMALLINT,
    anio_hasta    SMALLINT,
    pearson       NUMERIC(6, 4),
    spearman      NUMERIC(6, 4),
    p_valor       NUMERIC(6, 4),
    q_valor       NUMERIC(6, 4),
    lectura       TEXT,
    PRIMARY KEY (institucion, indicador_cmf, indicador_cne, tipo)
);

-- Campo de cruce entre fuentes: el año de dim_tiempo.
CREATE OR REPLACE VIEW mart.v_serie_cne_anual AS
WITH capacidad AS (
    SELECT t.anio,
           SUM(SUM(f.potencia_neta_mw)) OVER (ORDER BY t.anio) AS mw_total,
           SUM(SUM(f.potencia_neta_mw) FILTER (WHERE d.clasificacion = 'ERNC')) OVER (ORDER BY t.anio) AS mw_ernc
    FROM dw.fact_capacidad f
    JOIN dw.dim_tiempo t USING (id_tiempo)
    JOIN dw.dim_tecnologia d USING (id_tecnologia)
    GROUP BY t.anio
), comercio AS (
    SELECT t.anio,
           SUM(f.cantidad_kn) FILTER (WHERE f.flujo = 'I') AS importaciones,
           SUM(f.cantidad_kn) FILTER (WHERE f.flujo = 'E') AS exportaciones,
           COUNT(DISTINCT t.mes) FILTER (WHERE f.flujo = 'I') AS meses_i,
           COUNT(DISTINCT t.mes) FILTER (WHERE f.flujo = 'E') AS meses_e
    FROM dw.fact_comercio_exterior f
    JOIN dw.dim_tiempo t USING (id_tiempo)
    GROUP BY t.anio
)
SELECT anio, 'CAPACIDAD_ACUMULADA' AS indicador, mw_total AS valor FROM capacidad
UNION ALL SELECT anio, 'PCT_ERNC_CAPACIDAD', mw_ernc / NULLIF(mw_total, 0) * 100 FROM capacidad
UNION ALL SELECT anio, 'IMPORTACIONES', importaciones FROM comercio WHERE meses_i = 12
UNION ALL SELECT anio, 'EXPORTACIONES', exportaciones FROM comercio WHERE meses_e = 12
UNION ALL SELECT anio, 'IMPORTACION_NETA', importaciones - exportaciones FROM comercio WHERE meses_i = 12 AND meses_e = 12
UNION ALL SELECT anio, 'COBERTURA_EXPORTADORA', exportaciones / NULLIF(importaciones, 0) * 100
          FROM comercio WHERE meses_i = 12 AND meses_e = 12;

CREATE OR REPLACE VIEW mart.v_panel_cne_cmf AS
WITH cmf AS (
    SELECT institucion, anio, indicador, valor FROM mart.kpi_anual
    WHERE indicador IN ('ROA', 'ROE', 'APALANCAMIENTO')
    UNION ALL
    SELECT 'SISTEMA', anio, indicador, AVG(valor) FROM mart.kpi_anual
    WHERE indicador IN ('ROA', 'ROE', 'APALANCAMIENTO')
    GROUP BY anio, indicador
)
SELECT c.institucion, c.anio, c.indicador AS indicador_cmf, c.valor AS valor_cmf,
       s.indicador AS indicador_cne, s.valor AS valor_cne
FROM cmf c
JOIN mart.v_serie_cne_anual s USING (anio);
