-- =====================================================================
-- HidroDatos · complementos del equipo (correr después del script 01)
-- Tablas que agregamos para los Laboratorios 2 y 3:
--   staging.*                          área intermedia entre validar_calidad() y cargar_silver()
--   etl_control.reporte_calidad        reporte por dimensión y decisión sobre cada lote
--   quarantine.estaciones_rechazadas   estaciones que incumplen R9 (fuera de la cuenca o en (0,0))
--   psql -d hidrodatos -f sql/05_complementos_equipo.sql
-- =====================================================================
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS staging CASCADE;
CREATE SCHEMA staging;
COMMENT ON SCHEMA staging IS 'Lecturas válidas y capas reparadas de cada lote, listas para Silver (las tablas las crea el pipeline).';

DROP TABLE IF EXISTS etl_control.reporte_calidad;
CREATE TABLE etl_control.reporte_calidad (
    id                  BIGSERIAL PRIMARY KEY,
    run_id              TEXT NOT NULL,
    dimension           TEXT NOT NULL,
    reglas              TEXT,
    total_registros     INTEGER,
    validos             INTEGER,
    pct_calidad         NUMERIC(6,2),
    umbral              TEXT,
    estado              TEXT CHECK (estado IN ('Verde', 'Amarillo', 'Rojo')),
    decision_lote       TEXT CHECK (decision_lote IN ('Publicar en Gold', 'Publicar con advertencia', 'Retener el lote')),
    tasa_rechazo_valor  NUMERIC(6,2),
    generado_en         TIMESTAMP DEFAULT now()
);
CREATE INDEX ON etl_control.reporte_calidad (run_id);

DROP TABLE IF EXISTS quarantine.estaciones_rechazadas;
CREATE TABLE quarantine.estaciones_rechazadas (
    id                 BIGSERIAL PRIMARY KEY,
    estacion_id        TEXT,
    registro_original  JSONB,
    regla              TEXT NOT NULL,
    motivo             TEXT,
    _id_ejecucion      TEXT,
    fecha              TIMESTAMP DEFAULT now()
);
