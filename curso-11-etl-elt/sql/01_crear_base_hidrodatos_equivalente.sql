-- =====================================================================
-- HidroDatos · estructura de la base (equivalente al script 01 del curso)
-- Úselo cuando no tenga la carpeta de recursos del curso (por ejemplo, con los datos de prueba).
-- Crea los esquemas mant, bronze, silver, gold, etl_control y quarantine con las mismas tablas
-- que espera el pipeline. Se puede ejecutar varias veces: borra y vuelve a crear.
--   psql -d hidrodatos -f sql/01_crear_base_hidrodatos_equivalente.sql
-- =====================================================================
CREATE EXTENSION IF NOT EXISTS postgis;

DROP SCHEMA IF EXISTS mant, bronze, silver, gold, etl_control, quarantine CASCADE;

-- F1 · sistema de mantenimiento (origen, solo lectura para el pipeline)
CREATE SCHEMA mant;
CREATE TABLE mant.ordenes_trabajo (
    id_orden            BIGINT PRIMARY KEY,
    id_activo           TEXT,
    fecha_apertura      TIMESTAMP NOT NULL,
    fecha_cierre        TIMESTAMP,
    estado              TEXT,
    tipo_mantenimiento  TEXT,
    costo               NUMERIC(12,2),
    descripcion         TEXT,
    updated_at          TIMESTAMP NOT NULL          -- campo de control (marca de agua)
);
CREATE INDEX ON mant.ordenes_trabajo (updated_at);

-- Bronze: las tablas las crea el pipeline (dato crudo + columnas técnicas)
CREATE SCHEMA bronze;

-- Silver: limpio, tipado, deduplicado y validado; geometrías en EPSG:32617
CREATE SCHEMA silver;
CREATE TABLE silver.activos (
    id_activo TEXT PRIMARY KEY, nombre TEXT, tipo_activo TEXT, ubicacion_id TEXT,
    fecha_instalacion DATE, criticidad TEXT, _id_ejecucion TEXT, _fecha_carga TIMESTAMP DEFAULT now()
);
CREATE TABLE silver.ordenes_trabajo (
    id_orden BIGINT PRIMARY KEY, id_activo TEXT, fecha_apertura TIMESTAMP, fecha_cierre TIMESTAMP,
    estado TEXT, tipo_mantenimiento TEXT, costo NUMERIC(12,2), updated_at TIMESTAMP,
    _id_ejecucion TEXT, _fecha_carga TIMESTAMP DEFAULT now()
);
CREATE TABLE silver.lecturas (
    estacion_id TEXT NOT NULL, ts TIMESTAMP NOT NULL, lluvia_mm NUMERIC(6,1), nivel_m NUMERIC(6,2),
    temp_c NUMERIC(4,1), _id_ejecucion TEXT, _fecha_carga TIMESTAMP DEFAULT now(),
    PRIMARY KEY (estacion_id, ts)
);
CREATE TABLE silver.estaciones (
    estacion_id TEXT PRIMARY KEY, nombre TEXT, tipo TEXT, elevacion_m NUMERIC(7,1), activa BOOLEAN,
    geom geometry(Point, 32617)
);
CREATE INDEX ON silver.estaciones USING GIST (geom);
CREATE TABLE silver.subcuencas (
    id_subcuenca TEXT PRIMARY KEY, nombre TEXT, cod_cuenca TEXT, area_km2 NUMERIC(10,2),
    geom geometry(MultiPolygon, 32617)
);
CREATE INDEX ON silver.subcuencas USING GIST (geom);

-- Gold: productos para consumo
CREATE SCHEMA gold;
CREATE TABLE gold.disponibilidad_activos_diaria (
    fecha DATE NOT NULL, id_activo TEXT NOT NULL, tipo_activo TEXT, id_subcuenca TEXT,
    ordenes_abiertas INTEGER, ordenes_cerradas INTEGER, horas_fuera_servicio NUMERIC(8,2), _id_ejecucion TEXT,
    PRIMARY KEY (fecha, id_activo)
);
CREATE TABLE gold.lluvia_subcuenca_diaria (
    fecha DATE NOT NULL, id_subcuenca TEXT NOT NULL, nombre TEXT, lluvia_acumulada_mm NUMERIC(8,1),
    nivel_max_m NUMERIC(6,2), n_estaciones INTEGER, geom geometry(MultiPolygon, 32617), _id_ejecucion TEXT,
    PRIMARY KEY (fecha, id_subcuenca)
);

-- Control: marcas de agua y auditoría
CREATE SCHEMA etl_control;
CREATE TABLE etl_control.watermark (
    fuente TEXT PRIMARY KEY, ultimo_valor TIMESTAMP NOT NULL, actualizado_en TIMESTAMP DEFAULT now()
);
INSERT INTO etl_control.watermark (fuente, ultimo_valor) VALUES
    ('ordenes_trabajo', '1900-01-01'), ('lecturas_api', '1900-01-01');
CREATE TABLE etl_control.auditoria_ejecucion (
    id BIGSERIAL PRIMARY KEY, run_id TEXT NOT NULL, dag_id TEXT, task_id TEXT, inicio TIMESTAMP, fin TIMESTAMP,
    filas_leidas INTEGER, filas_escritas INTEGER, filas_rechazadas INTEGER,
    estado TEXT CHECK (estado IN ('running', 'success', 'failed', 'skipped')), mensaje_error TEXT
);
CREATE INDEX ON etl_control.auditoria_ejecucion (run_id);

-- Cuarentena
CREATE SCHEMA quarantine;
CREATE TABLE quarantine.lecturas_rechazadas (
    id BIGSERIAL PRIMARY KEY, registro_original JSONB NOT NULL, regla TEXT NOT NULL, motivo TEXT,
    _id_ejecucion TEXT, fecha TIMESTAMP DEFAULT now(), reprocesado BOOLEAN DEFAULT FALSE
);
CREATE VIEW quarantine.resumen_rechazos AS
SELECT _id_ejecucion, regla, COUNT(*) AS registros
FROM quarantine.lecturas_rechazadas GROUP BY _id_ejecucion, regla;
