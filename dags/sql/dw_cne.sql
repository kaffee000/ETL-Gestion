-- Carga de staging a dw. Idempotente: las dimensiones usan ON CONFLICT y los hechos
-- reemplazan la partición de años pedida (:anio_desde a :anio_hasta) en una sola transacción.

-- ------------------------------------------------------------------ Dimensiones
INSERT INTO dw.dim_region (id_region, nombre)
SELECT id_region, nombre FROM staging.cne_region
ON CONFLICT (id_region) DO UPDATE SET nombre = EXCLUDED.nombre;

INSERT INTO dw.dim_combustible (codigo, tipo_atencion, unidad)
SELECT combustible, MAX(tipo_atencion), MAX(unidad) FROM staging.cne_estacion_precio GROUP BY combustible
ON CONFLICT (codigo) DO UPDATE SET tipo_atencion = EXCLUDED.tipo_atencion, unidad = EXCLUDED.unidad;

INSERT INTO dw.dim_distribuidor (marca)
SELECT DISTINCT marca FROM staging.cne_estacion_precio
ON CONFLICT (marca) DO NOTHING;

INSERT INTO dw.dim_tecnologia (tecnologia, clasificacion, es_renovable)
SELECT tecnologia, clasificacion,
       (tecnologia ~* 'solar|fotovolt|e[oó]lic|hidr[aá]ulic|pasada|embalse|geot[eé]rm|biomasa|biog[aá]s|mareomotr')
FROM (SELECT tecnologia, clasificacion FROM staging.cne_generacion
      UNION SELECT tecnologia, clasificacion FROM staging.cne_capacidad) x
ON CONFLICT (tecnologia, clasificacion) DO NOTHING;

INSERT INTO dw.dim_producto (producto)
SELECT producto FROM staging.cne_venta
UNION SELECT producto FROM staging.cne_comercio
ON CONFLICT (producto) DO NOTHING;

-- ------------------------------------------------------------------ Foto diaria de precios
-- La API solo entrega el precio vigente: cada día agrega su partición y así se construye historia.
INSERT INTO dw.fact_precio_combustible
    (id_tiempo, codigo_estacion, id_combustible, id_region, id_distribuidor, precio, fecha_actualizacion)
SELECT to_char(s.fecha_snapshot, 'YYYYMMDD')::INTEGER, s.codigo_estacion, c.id_combustible, s.id_region,
       d.id_distribuidor, s.precio, s.fecha_actualizacion
FROM staging.cne_estacion_precio s
JOIN dw.dim_combustible c ON c.codigo = s.combustible
JOIN dw.dim_distribuidor d ON d.marca = s.marca
ON CONFLICT (id_tiempo, codigo_estacion, id_combustible) DO UPDATE SET
    id_region = EXCLUDED.id_region, id_distribuidor = EXCLUDED.id_distribuidor,
    precio = EXCLUDED.precio, fecha_actualizacion = EXCLUDED.fecha_actualizacion;

-- ------------------------------------------------------------------ Generación (cierre de mes)
DELETE FROM dw.fact_generacion f USING dw.dim_tiempo t
WHERE f.id_tiempo = t.id_tiempo AND t.anio BETWEEN :anio_desde AND :anio_hasta;
INSERT INTO dw.fact_generacion (id_tiempo, id_tecnologia, id_region, sistema, generacion_kwh)
SELECT to_char((make_date(s.anio, s.mes, 1) + INTERVAL '1 month - 1 day')::DATE, 'YYYYMMDD')::INTEGER,
       d.id_tecnologia, s.id_region, s.sistema, SUM(s.generacion_kwh)
FROM staging.cne_generacion s
JOIN dw.dim_tecnologia d USING (tecnologia, clasificacion)
WHERE s.anio BETWEEN :anio_desde AND :anio_hasta
GROUP BY 1, 2, 3, 4;

-- ------------------------------------------------------------------ Capacidad (31-dic del año de servicio)
DELETE FROM dw.fact_capacidad f USING dw.dim_tiempo t
WHERE f.id_tiempo = t.id_tiempo AND t.anio BETWEEN :anio_desde AND :anio_hasta;
INSERT INTO dw.fact_capacidad (id_tiempo, id_tecnologia, id_region, potencia_neta_mw, unidades)
SELECT s.anio_servicio * 10000 + 1231, d.id_tecnologia, s.id_region, SUM(s.potencia_neta_mw), COUNT(*)
FROM staging.cne_capacidad s
JOIN dw.dim_tecnologia d USING (tecnologia, clasificacion)
WHERE s.anio_servicio BETWEEN :anio_desde AND :anio_hasta
GROUP BY 1, 2, 3;

-- ------------------------------------------------------------------ Ventas (cierre de mes)
DELETE FROM dw.fact_venta_combustible f USING dw.dim_tiempo t
WHERE f.id_tiempo = t.id_tiempo AND t.anio BETWEEN :anio_desde AND :anio_hasta;
INSERT INTO dw.fact_venta_combustible (id_tiempo, id_region, id_producto, volumen_m3)
SELECT to_char((make_date(s.anio, s.mes, 1) + INTERVAL '1 month - 1 day')::DATE, 'YYYYMMDD')::INTEGER,
       s.id_region, p.id_producto, SUM(s.volumen_m3)
FROM staging.cne_venta s
JOIN dw.dim_producto p USING (producto)
WHERE s.anio BETWEEN :anio_desde AND :anio_hasta
GROUP BY 1, 2, 3;

-- ------------------------------------------------------------------ Comercio exterior (cierre de mes)
DELETE FROM dw.fact_comercio_exterior f USING dw.dim_tiempo t
WHERE f.id_tiempo = t.id_tiempo AND t.anio BETWEEN :anio_desde AND :anio_hasta;
INSERT INTO dw.fact_comercio_exterior (id_tiempo, flujo, id_producto, cantidad_kn, cif)
SELECT to_char((make_date(s.anio, s.mes, 1) + INTERVAL '1 month - 1 day')::DATE, 'YYYYMMDD')::INTEGER,
       s.flujo, p.id_producto, SUM(s.cantidad_kn), SUM(s.cif)
FROM staging.cne_comercio s
JOIN dw.dim_producto p USING (producto)
WHERE s.anio BETWEEN :anio_desde AND :anio_hasta
GROUP BY 1, 2, 3;

-- ------------------------------------------------------------------ PIB regional EGA (31-dic)
DELETE FROM dw.fact_pib_regional f USING dw.dim_tiempo t
WHERE f.id_tiempo = t.id_tiempo AND t.anio BETWEEN :anio_desde AND :anio_hasta;
INSERT INTO dw.fact_pib_regional (id_tiempo, id_region, pib_ega)
SELECT s.anio * 10000 + 1231, s.id_region, SUM(s.pib_ega)
FROM staging.cne_pib_regional s
WHERE s.anio BETWEEN :anio_desde AND :anio_hasta
GROUP BY 1, 2;
