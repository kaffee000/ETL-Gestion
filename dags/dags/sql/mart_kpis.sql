-- Indicadores de gestión calculados en SQL sobre el modelo dimensional.
-- Idempotente: se reemplazan los resultados dentro de una sola transacción.

DELETE FROM mart.kpi_anual;

WITH valores AS (
    -- 1. ROA, 2. ROE y 3. Apalancamiento, por banco
    SELECT 'ROA' AS indicador, f.id_banco::TEXT AS institucion, t.anio,
           f.utilidad / NULLIF(f.activos, 0) * 100 AS valor
    FROM dw.fact_finanzas_banco f JOIN dw.dim_tiempo t USING (id_tiempo)
    UNION ALL
    SELECT 'ROE', f.id_banco::TEXT, t.anio, f.utilidad / NULLIF(f.patrimonio, 0) * 100
    FROM dw.fact_finanzas_banco f JOIN dw.dim_tiempo t USING (id_tiempo)
    UNION ALL
    SELECT 'APALANCAMIENTO', f.id_banco::TEXT, t.anio, f.pasivos / NULLIF(f.patrimonio, 0)
    FROM dw.fact_finanzas_banco f JOIN dw.dim_tiempo t USING (id_tiempo)
    UNION ALL
    -- 4. % ERNC de la capacidad y 5. Cobertura exportadora, nacional
    SELECT indicador, 'NACIONAL', anio, valor
    FROM mart.v_serie_cne_anual
    WHERE indicador IN ('PCT_ERNC_CAPACIDAD', 'COBERTURA_EXPORTADORA')
)
INSERT INTO mart.kpi_anual (indicador, institucion, anio, valor, variacion_anual, semaforo)
SELECT v.indicador, v.institucion, v.anio, ROUND(v.valor, 4),
       ROUND(v.valor - LAG(v.valor) OVER (PARTITION BY v.indicador, v.institucion ORDER BY v.anio), 4),
       CASE
           WHEN v.valor IS NULL THEN 'sin_dato'
           WHEN d.mayor_es_mejor AND v.valor >= d.umbral_verde THEN 'verde'
           WHEN d.mayor_es_mejor AND v.valor < d.umbral_rojo THEN 'rojo'
           WHEN NOT d.mayor_es_mejor AND v.valor <= d.umbral_verde THEN 'verde'
           WHEN NOT d.mayor_es_mejor AND v.valor > d.umbral_rojo THEN 'rojo'
           ELSE 'amarillo'
       END
FROM valores v
JOIN mart.kpi_definicion d USING (indicador);

-- 6. Dispersión de precios por combustible, por región y nacional, según cada foto diaria
DELETE FROM mart.kpi_precio_combustible;

WITH base AS (
    SELECT t.fecha, c.codigo, c.unidad, r.nombre AS region, f.precio
    FROM dw.fact_precio_combustible f
    JOIN dw.dim_tiempo t USING (id_tiempo)
    JOIN dw.dim_combustible c USING (id_combustible)
    JOIN dw.dim_region r USING (id_region)
), agrupada AS (
    SELECT fecha, codigo, MAX(unidad) AS unidad, COALESCE(region, 'NACIONAL') AS region,
           COUNT(*) AS n_estaciones, AVG(precio) AS promedio,
           PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY precio) AS mediana,
           MIN(precio) AS minimo, MAX(precio) AS maximo, STDDEV_SAMP(precio) AS desviacion
    FROM base
    GROUP BY GROUPING SETS ((fecha, codigo, region), (fecha, codigo))
)
INSERT INTO mart.kpi_precio_combustible
    (fecha, codigo, unidad, region, n_estaciones, precio_promedio, precio_mediana, precio_min, precio_max,
     cv_pct, brecha_pct, semaforo)
SELECT a.fecha, a.codigo, a.unidad, a.region, a.n_estaciones, ROUND(a.promedio, 2), ROUND(a.mediana::NUMERIC, 2),
       a.minimo, a.maximo, ROUND(a.desviacion / NULLIF(a.promedio, 0) * 100, 2),
       ROUND((a.maximo - a.minimo) / NULLIF(a.minimo, 0) * 100, 2),
       CASE
           WHEN a.desviacion IS NULL THEN 'sin_dato'
           WHEN a.desviacion / NULLIF(a.promedio, 0) * 100 <= d.umbral_verde THEN 'verde'
           WHEN a.desviacion / NULLIF(a.promedio, 0) * 100 > d.umbral_rojo THEN 'rojo'
           ELSE 'amarillo'
       END
FROM agrupada a
JOIN mart.kpi_definicion d ON d.indicador = 'CV_PRECIO_COMBUSTIBLE';

-- Apoyo al análisis de precios: participación de marcas y concentración (HHI)
DELETE FROM mart.participacion_distribuidor;

WITH estaciones AS (
    SELECT DISTINCT t.fecha, f.codigo_estacion, d.marca
    FROM dw.fact_precio_combustible f
    JOIN dw.dim_tiempo t USING (id_tiempo)
    JOIN dw.dim_distribuidor d USING (id_distribuidor)
), marcas AS (
    SELECT fecha, marca, COUNT(*) AS n,
           COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (PARTITION BY fecha) AS pct
    FROM estaciones
    GROUP BY fecha, marca
)
INSERT INTO mart.participacion_distribuidor (fecha, marca, n_estaciones, participacion_pct, hhi_mercado)
SELECT fecha, marca, n, ROUND(pct, 2), ROUND(SUM(pct * pct) OVER (PARTITION BY fecha), 2)
FROM marcas;
