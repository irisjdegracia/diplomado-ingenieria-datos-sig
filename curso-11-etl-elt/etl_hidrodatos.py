"""
etl_hidrodatos.py · Pipeline del caso HidroDatos (Curso 11 · Procesos ETL/ELT Avanzados)
Participante: Iris De Gracia · parte del código base del curso y completa los laboratorios:

    Laboratorio No. 1 · extracción incremental y completa, Bronze con columnas técnicas,
                        Silver idempotente (UPSERT) y Gold por rango de fechas
    Laboratorio No. 2 · validar_calidad(): reglas R1–R10, cuarentena y reporte por dimensión
    Laboratorio No. 3 · auditoría, puerta de calidad (lote_publicable) y alertas (ver dags/)

Flujo (mismo orden que el DAG hidrodatos_diario):
    extraer_ordenes · extraer_activos · extraer_api · extraer_geo   (en paralelo)
      → validar_calidad → cargar_silver → decidir_publicacion → construir_gold → reporte_calidad

Configuración por variables de entorno (o archivo .env, ver .env.ejemplo): PG_URL, API_URL, DATOS_DIR.
Sin Airflow:  python etl_hidrodatos.py --desde 2026-10-01 --hasta 2026-10-31
"""
import argparse
import json
import os
import time
import uuid
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
from sqlalchemy import create_engine, inspect, text

import validaciones_calidad as vc

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

PG_URL = os.environ.get("PG_URL", "postgresql+psycopg2://postgres:postgres@localhost:5432/hidrodatos")
API_URL = os.environ.get("API_URL", "http://localhost:8000")
DATOS_DIR = Path(os.environ.get("DATOS_DIR", "../01_datasets"))
REPORTES_DIR = Path(os.environ.get("REPORTES_DIR", Path(__file__).resolve().parent / "reportes"))
TEAMS_WEBHOOK_URL = os.environ.get("TEAMS_WEBHOOK_URL")      # opcional: alertas a un canal de Teams
CRS_TRABAJO = 32617
COLUMNAS_F2 = ["id_activo", "nombre", "tipo", "ubicacion_id", "fecha_instalacion", "criticidad"]
COLUMNAS_F3 = ["estacion_id", "ts", "lluvia_mm", "nivel_m", "temp_c"]

engine = create_engine(PG_URL, future=True)


# ---------------------------------------------------------------------------
# Infraestructura: identificador de ejecución, marca de agua, auditoría y alertas
# ---------------------------------------------------------------------------
def nuevo_run_id(contexto=None):
    """En Airflow usa el run_id del DAG; fuera de Airflow, el run_id recibido o uno nuevo."""
    if contexto and contexto.get("run_id"):
        return contexto["run_id"]
    return f"manual__{datetime.now():%Y%m%dT%H%M%S}__{uuid.uuid4().hex[:6]}"


def leer_watermark(fuente):
    with engine.begin() as cx:
        return cx.execute(text("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente = :f"),
                          {"f": fuente}).scalar()


def registrar_auditoria(run_id, task_id, inicio, estado, leidas=0, escritas=0, rechazadas=0, error=None,
                        dag_id="hidrodatos_diario"):
    with engine.begin() as cx:
        cx.execute(text("""
            INSERT INTO etl_control.auditoria_ejecucion
                   (run_id, dag_id, task_id, inicio, fin, filas_leidas, filas_escritas, filas_rechazadas, estado, mensaje_error)
            VALUES (:run_id, :dag_id, :task_id, :inicio, now(), :l, :e, :r, :estado, :error)"""),
            {"run_id": run_id, "dag_id": dag_id, "task_id": task_id, "inicio": inicio,
             "l": int(leidas), "e": int(escritas), "r": int(rechazadas), "estado": estado, "error": error})


def enviar_alerta(mensaje):
    """Imprime la alerta y, si existe TEAMS_WEBHOOK_URL, la publica en el canal de Teams del proyecto."""
    print(f"ALERTA · {mensaje}")
    if TEAMS_WEBHOOK_URL:
        try:
            requests.post(TEAMS_WEBHOOK_URL, json={"text": mensaje}, timeout=10)
        except requests.RequestException as e:
            print("No se pudo enviar la alerta a Teams:", e)


def tarea(nombre):
    """Decorador: registra cada tarea en la auditoría (success o failed) y vuelve a lanzar el error,
    para que Airflow aplique los reintentos y el on_failure_callback."""
    def envoltura(funcion):
        def ejecutar_tarea(**contexto):
            run_id, inicio = nuevo_run_id(contexto), datetime.now()
            contexto["run_id"] = run_id
            try:
                res = funcion(**contexto) or {}
                registrar_auditoria(run_id, nombre, inicio, "success", res.get("leidas", 0),
                                    res.get("escritas", 0), res.get("rechazadas", 0))
                return res
            except Exception as e:
                registrar_auditoria(run_id, nombre, inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
                raise
        ejecutar_tarea.__name__ = nombre
        ejecutar_tarea.__doc__ = funcion.__doc__
        return ejecutar_tarea
    return envoltura


def agregar_columnas_tecnicas(df, fuente, run_id):
    df = df.copy()
    df["_fuente"] = fuente
    df["_fecha_ingesta"] = pd.Timestamp.now()
    df["_id_ejecucion"] = run_id
    df["_hash_registro"] = pd.util.hash_pandas_object(df.drop(columns=["_fecha_ingesta", "_id_ejecucion"]),
                                                      index=False).astype(str)
    return df


def cargar_bronze(df, tabla, run_id):
    """Bronze conserva el dato crudo: se agrega (append), nunca se transforma.
    Para que repetir una corrida no duplique, primero se borra lo que ya cargó el mismo run_id."""
    if inspect(engine).has_table(tabla, schema="bronze"):
        with engine.begin() as cx:
            cx.execute(text(f'DELETE FROM bronze."{tabla}" WHERE _id_ejecucion = :r'), {"r": run_id})
    df.to_sql(tabla, engine, schema="bronze", if_exists="append", index=False, method="multi", chunksize=2000)
    return len(df)


# ---------------------------------------------------------------------------
# Extracción (Laboratorio No. 1)
# ---------------------------------------------------------------------------
@tarea("extraer_ordenes")
def extraer_ordenes(**contexto):
    """F1 · carga incremental por marca de agua (updated_at). La marca se mueve en cargar_silver()."""
    run_id = contexto["run_id"]
    wm = leer_watermark("ordenes_trabajo")
    df = pd.read_sql(text("SELECT * FROM mant.ordenes_trabajo WHERE updated_at > :wm"), engine, params={"wm": wm})
    n = cargar_bronze(agregar_columnas_tecnicas(df, "F1", run_id), "ordenes_trabajo", run_id) if len(df) else 0
    return {"leidas": len(df), "escritas": n, "filas": n,
            "nuevo_watermark": str(df["updated_at"].max()) if n else None}


@tarea("extraer_activos")
def extraer_activos(**contexto):
    """F2 · carga completa del catálogo (CSV semanal, sin campo de control).
    Antes de reemplazar Bronze se valida que el archivo y sus columnas existan: si falla,
    Bronze y Silver conservan el último catálogo válido."""
    run_id = contexto["run_id"]
    archivo = DATOS_DIR / "F2_activos" / "activos_catalogo.csv"
    if not archivo.exists():
        raise FileNotFoundError(f"No existe el catálogo de activos: {archivo}")
    df = pd.read_csv(archivo, dtype=str)
    faltan = [c for c in COLUMNAS_F2 if c not in df.columns]
    if faltan:
        raise ValueError(f"Cambio de esquema en F2: faltan {faltan} (llegaron {list(df.columns)})")
    with engine.begin() as cx:
        cx.execute(text("DROP TABLE IF EXISTS bronze.activos_catalogo"))      # carga completa: reemplazo total
    n = cargar_bronze(agregar_columnas_tecnicas(df, "F2", run_id), "activos_catalogo", run_id)
    return {"leidas": len(df), "escritas": n}


def _get_con_reintentos(url, params, intentos=3, espera=5, timeout=10):
    """Reintenta ante errores 5xx o de conexión, con espera exponencial (5 s y 10 s)."""
    motivo = ""
    for k in range(1, intentos + 1):
        try:
            r = requests.get(url, params=params, timeout=timeout)
            if r.status_code < 500:
                r.raise_for_status()
                return r.json()
            motivo = f"HTTP {r.status_code}"
        except (requests.ConnectionError, requests.Timeout) as e:
            motivo = type(e).__name__
        if k < intentos:
            print(f"Intento {k} fallido ({motivo}); nuevo intento en {espera * 2 ** (k - 1)} s")
            time.sleep(espera * 2 ** (k - 1))
    raise RuntimeError(f"La API no respondió después de {intentos} intentos ({motivo})")


@tarea("extraer_api")
def extraer_api(**contexto):
    """F3 · carga incremental desde la API con ?desde= (marca de agua) y paginación.
    Si cambia el esquema (p. ej., lluvia_mm llega como precip_mm) se detiene antes de escribir en Bronze.
    La nueva marca de agua (última ts válida y no futura) se guarda en cargar_silver()."""
    run_id = contexto["run_id"]
    wm = leer_watermark("lecturas_api")
    registros, pagina = [], 1
    while True:
        resp = _get_con_reintentos(f"{API_URL}/lecturas",
                                   {"desde": wm.strftime("%Y-%m-%dT%H:%M:%S"), "pagina": pagina, "limite": 10000})
        registros.extend(resp["datos"])
        if pagina >= resp["total_paginas"]:
            break
        pagina += 1
    df = pd.DataFrame(registros)
    if len(df):
        faltan = [c for c in COLUMNAS_F3 if c not in df.columns]
        if faltan:
            raise ValueError(f"Cambio de esquema en la API: faltan {faltan} (llegaron {list(df.columns)})")
        df = df[COLUMNAS_F3].astype(str)                     # Bronze guarda el dato tal como llegó
    n = cargar_bronze(agregar_columnas_tecnicas(df, "F3", run_id), "lecturas_api", run_id) if len(df) else 0
    return {"leidas": len(df), "escritas": n}


@tarea("extraer_geo")
def extraer_geo(**contexto):
    """F4 y F5 · capas geoespaciales; Bronze conserva el CRS original."""
    import geopandas as gpd
    run_id = contexto["run_id"]
    est = gpd.read_file(DATOS_DIR / "F4_estaciones" / "estaciones.gpkg")
    sub = gpd.read_file(DATOS_DIR / "F5_subcuencas" / "subcuencas.shp")
    print("CRS F4:", est.crs.to_epsg() if est.crs else None, "| CRS F5:", sub.crs.to_epsg() if sub.crs else None)
    for gdf, fuente in ((est, "F4"), (sub, "F5")):
        gdf["_fuente"], gdf["_id_ejecucion"] = fuente, run_id
    est.to_postgis("estaciones", engine, schema="bronze", if_exists="replace")
    sub.to_postgis("subcuencas", engine, schema="bronze", if_exists="replace")
    return {"leidas": len(est) + len(sub), "escritas": len(est) + len(sub)}


# ---------------------------------------------------------------------------
# Calidad (Laboratorio No. 2)
# ---------------------------------------------------------------------------
def enviar_a_cuarentena(rechazados, run_id, tabla="lecturas_rechazadas"):
    """Guarda cada registro rechazado con su regla principal, el motivo y el registro original (JSONB)."""
    with engine.begin() as cx:
        cx.execute(text(f"DELETE FROM quarantine.{tabla} WHERE _id_ejecucion = :r"), {"r": run_id})
        if rechazados is None or rechazados.empty:
            return 0
        tecnicas = [c for c in rechazados.columns if c in ("_regla", "_motivo")]
        def limpio(v):                                         # NaN/NaT no son JSON válido → null
            return None if (not isinstance(v, (list, dict)) and pd.isna(v)) else v
        filas = [{"reg": json.dumps({k: limpio(v) for k, v in r.items() if k not in tecnicas},
                                    ensure_ascii=False, default=str),
                  "regla": r["_regla"], "motivo": r["_motivo"], "run": run_id}
                 for r in rechazados.to_dict(orient="records")]
        if tabla == "lecturas_rechazadas":
            cx.execute(text("INSERT INTO quarantine.lecturas_rechazadas (registro_original, regla, motivo, _id_ejecucion) "
                            "VALUES (CAST(:reg AS jsonb), :regla, :motivo, :run)"), filas)
        else:
            for f, r in zip(filas, rechazados.to_dict(orient="records")):
                f["est"] = r["estacion_id"]
            cx.execute(text("INSERT INTO quarantine.estaciones_rechazadas (estacion_id, registro_original, regla, motivo, _id_ejecucion) "
                            "VALUES (:est, CAST(:reg AS jsonb), :regla, :motivo, :run)"), filas)
    return len(filas)


@tarea("validar_calidad")
def validar_calidad(**contexto):
    """Aplica R2 y R9 a las capas y R1, R3–R8 y R10 a las lecturas del lote; envía los rechazados a
    cuarentena, deja los válidos en staging para cargar_silver() y guarda el reporte por dimensión."""
    import geopandas as gpd
    run_id = contexto["run_id"]

    # Capas: R2 (reparar subcuencas) y R9 (estaciones fuera de la cuenca o en (0,0))
    est_b = gpd.read_postgis("SELECT * FROM bronze.estaciones", engine, geom_col="geometry")
    sub_b = gpd.read_postgis("SELECT * FROM bronze.subcuencas", engine, geom_col="geometry")
    est_ok, est_rech, sub_ok, geo = vc.validar_geometrias(est_b, sub_b)
    print("Geoespacial:", geo)
    est_ok.to_postgis("estaciones", engine, schema="staging", if_exists="replace")
    sub_ok.to_postgis("subcuencas", engine, schema="staging", if_exists="replace")
    enviar_a_cuarentena(est_rech, run_id, tabla="estaciones_rechazadas")

    # Lecturas del lote
    if inspect(engine).has_table("lecturas_api", schema="bronze"):
        lect = pd.read_sql(text("SELECT * FROM bronze.lecturas_api WHERE _id_ejecucion = :r"), engine, params={"r": run_id})
    else:
        lect = pd.DataFrame(columns=COLUMNAS_F3)
    validos, rechazados, fallas = vc.validar(lect, estaciones_validas=set(est_ok["estacion_id"]))
    validos["_id_ejecucion"] = run_id
    # Las advertencias (R8, R10) pasan a Silver; se limpian solo los valores que no caben en la columna
    validos.loc[validos["temp_c"].abs() >= 1000, "temp_c"] = None
    validos.loc[validos["nivel_m"].abs() >= 10000, "nivel_m"] = None
    validos.to_sql("lecturas_validas", engine, schema="staging", if_exists="replace", index=False,
                   method="multi", chunksize=2000)
    n_rech = enviar_a_cuarentena(rechazados, run_id)

    # Reporte por dimensión y decisión sobre el lote
    reporte = vc.reporte_dimensiones(validos, fallas, len(lect), geo)
    decision, tasa = vc.decidir_lote(reporte, fallas, len(lect))
    reporte["run_id"], reporte["decision_lote"], reporte["tasa_rechazo_valor"] = run_id, decision, tasa
    with engine.begin() as cx:
        cx.execute(text("DELETE FROM etl_control.reporte_calidad WHERE run_id = :r"), {"r": run_id})
    reporte.to_sql("reporte_calidad", engine, schema="etl_control", if_exists="append", index=False)
    print(f"Lote {run_id}: {len(lect)} lecturas · {len(validos)} válidas · {n_rech} a cuarentena · "
          f"rechazo por error de valor {tasa} % · decisión: {decision}")
    return {"leidas": len(lect), "escritas": len(validos), "rechazadas": n_rech, "decision": decision}


def lote_publicable(**contexto):
    """Puerta de calidad antes de Gold (ShortCircuitOperator en el DAG): False si el lote se retiene."""
    run_id = nuevo_run_id(contexto)
    with engine.begin() as cx:
        decision = cx.execute(text("SELECT decision_lote FROM etl_control.reporte_calidad WHERE run_id = :r LIMIT 1"),
                              {"r": run_id}).scalar()
    if decision is None or decision == "Retener el lote":
        enviar_alerta(f"Lote {run_id} retenido: Gold no se actualiza. Revise la cuarentena y el reporte de calidad.")
        return False
    return True


decidir_publicacion = lote_publicable


# ---------------------------------------------------------------------------
# Silver (Laboratorio No. 1): todo en una transacción, junto con las marcas de agua
# ---------------------------------------------------------------------------
SQL_SILVER_ORDENES = """
INSERT INTO silver.ordenes_trabajo AS s
       (id_orden, id_activo, fecha_apertura, fecha_cierre, estado, tipo_mantenimiento, costo, updated_at, _id_ejecucion)
SELECT DISTINCT ON (id_orden)
       id_orden, UPPER(TRIM(id_activo)), fecha_apertura, fecha_cierre,
       CASE                                                  -- estados escritos de varias formas
            WHEN UPPER(TRIM(estado)) LIKE 'CERRAD%'  OR UPPER(TRIM(estado)) = 'CLOSED' THEN 'CERRADA'
            WHEN UPPER(TRIM(estado)) LIKE '%PROCES%'                                   THEN 'EN PROCESO'
            WHEN UPPER(TRIM(estado)) LIKE 'ABIERT%'  OR UPPER(TRIM(estado)) = 'OPEN'   THEN 'ABIERTA'
            WHEN UPPER(TRIM(estado)) LIKE 'CANCEL%'                                    THEN 'CANCELADA'
            ELSE UPPER(TRIM(estado))
       END,
       TRIM(tipo_mantenimiento), costo, updated_at, _id_ejecucion
FROM   bronze.ordenes_trabajo
WHERE  _id_ejecucion = :run_id
ORDER  BY id_orden, updated_at DESC
ON CONFLICT (id_orden) DO UPDATE
   SET estado = EXCLUDED.estado, fecha_cierre = EXCLUDED.fecha_cierre, costo = EXCLUDED.costo,
       updated_at = EXCLUDED.updated_at, _id_ejecucion = EXCLUDED._id_ejecucion, _fecha_carga = now()
"""

SQL_SILVER_ACTIVOS = """
INSERT INTO silver.activos (id_activo, nombre, tipo_activo, ubicacion_id, fecha_instalacion, criticidad, _id_ejecucion)
SELECT DISTINCT ON (UPPER(TRIM(id_activo)))
       UPPER(TRIM(id_activo)), TRIM(nombre), UPPER(TRIM(tipo)), UPPER(TRIM(ubicacion_id)),
       CASE WHEN fecha_instalacion ~ '^\\d{4}-\\d{2}-\\d{2}$' THEN fecha_instalacion::date END,
       INITCAP(TRIM(criticidad)), _id_ejecucion
FROM   bronze.activos_catalogo
WHERE  NULLIF(TRIM(id_activo), '') IS NOT NULL
ORDER  BY UPPER(TRIM(id_activo)), _fecha_ingesta DESC
ON CONFLICT (id_activo) DO UPDATE
   SET nombre = EXCLUDED.nombre, tipo_activo = EXCLUDED.tipo_activo, ubicacion_id = EXCLUDED.ubicacion_id,
       fecha_instalacion = EXCLUDED.fecha_instalacion, criticidad = EXCLUDED.criticidad,
       _id_ejecucion = EXCLUDED._id_ejecucion, _fecha_carga = now()
"""

SQL_SILVER_LECTURAS = """
INSERT INTO silver.lecturas (estacion_id, ts, lluvia_mm, nivel_m, temp_c, _id_ejecucion)
SELECT estacion_id, ts, lluvia_mm, nivel_m, temp_c, _id_ejecucion
FROM   staging.lecturas_validas
WHERE  _id_ejecucion = :run_id
ON CONFLICT (estacion_id, ts) DO UPDATE
   SET lluvia_mm = EXCLUDED.lluvia_mm, nivel_m = EXCLUDED.nivel_m, temp_c = EXCLUDED.temp_c,
       _id_ejecucion = EXCLUDED._id_ejecucion, _fecha_carga = now()
"""

SQL_SILVER_GEO = [
    "TRUNCATE silver.estaciones, silver.subcuencas",
    """INSERT INTO silver.estaciones (estacion_id, nombre, tipo, elevacion_m, activa, geom)
       SELECT estacion_id::text, nombre::text, tipo::text, NULLIF(elevacion_m::text, '')::numeric,
              COALESCE(activa::text::boolean, TRUE), ST_SetSRID(geom, 32617)::geometry(Point, 32617)
       FROM staging.estaciones""",
    """INSERT INTO silver.subcuencas (id_subcuenca, nombre, cod_cuenca, area_km2, geom)
       SELECT id_subcuenca::text, nombre::text, cod_cuenca::text, NULLIF(area_km2::text, '')::numeric,
              ST_Multi(ST_SetSRID(geom, 32617))::geometry(MultiPolygon, 32617)
       FROM staging.subcuencas""",
]

# Nueva marca de agua de F3: la última ts del lote en ISO 8601 y no futura (las fechas futuras no la mueven)
SQL_NUEVO_WM_LECTURAS = r"""
SELECT MAX(t) FROM (
    SELECT CASE WHEN ts ~ '^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$' THEN ts::timestamp END AS t
    FROM   bronze.lecturas_api WHERE _id_ejecucion = :r) x
WHERE  t <= now()
"""


@tarea("cargar_silver")
def cargar_silver(**contexto):
    """UPSERT de órdenes, activos y lecturas, reemplazo de estaciones y subcuencas (EPSG:32617) y
    actualización de las marcas de agua, todo en UNA transacción: si algo falla, nada cambia."""
    run_id = contexto["run_id"]
    tablas = {t: inspect(engine).has_table(t, schema=s) for s, t in
              (("bronze", "ordenes_trabajo"), ("bronze", "activos_catalogo"), ("bronze", "lecturas_api"),
               ("staging", "lecturas_validas"), ("staging", "estaciones"))}
    escritas = 0
    with engine.begin() as cx:
        if tablas["ordenes_trabajo"]:
            escritas += cx.execute(text(SQL_SILVER_ORDENES), {"run_id": run_id}).rowcount
            wm = cx.execute(text("SELECT MAX(updated_at) FROM bronze.ordenes_trabajo WHERE _id_ejecucion = :r"),
                            {"r": run_id}).scalar()
            if wm:
                cx.execute(text("UPDATE etl_control.watermark SET ultimo_valor = :v, actualizado_en = now() "
                                "WHERE fuente = 'ordenes_trabajo'"), {"v": wm})
        if tablas["activos_catalogo"]:                        # si F2 falló, queda el último catálogo válido
            escritas += cx.execute(text(SQL_SILVER_ACTIVOS)).rowcount
        if tablas["estaciones"]:
            for sql in SQL_SILVER_GEO:
                cx.execute(text(sql))
        if tablas["lecturas_validas"]:
            escritas += cx.execute(text(SQL_SILVER_LECTURAS), {"run_id": run_id}).rowcount
        if tablas["lecturas_api"]:
            wm = cx.execute(text(SQL_NUEVO_WM_LECTURAS), {"r": run_id}).scalar()
            if wm:
                cx.execute(text("UPDATE etl_control.watermark SET ultimo_valor = :v, actualizado_en = now() "
                                "WHERE fuente = 'lecturas_api'"), {"v": wm})
    return {"escritas": escritas}


# ---------------------------------------------------------------------------
# Gold: reemplazo por rango de fechas (DELETE + INSERT en una transacción) → idempotente
# ---------------------------------------------------------------------------
SQL_GOLD_DISPONIBILIDAD = """
DELETE FROM gold.disponibilidad_activos_diaria WHERE fecha BETWEEN :desde AND :hasta;
INSERT INTO gold.disponibilidad_activos_diaria
       (fecha, id_activo, tipo_activo, id_subcuenca, ordenes_abiertas, ordenes_cerradas, horas_fuera_servicio, _id_ejecucion)
SELECT o.fecha_apertura::date, o.id_activo, a.tipo_activo, sc.id_subcuenca,
       COUNT(*) FILTER (WHERE o.estado <> 'CERRADA'),
       COUNT(*) FILTER (WHERE o.estado = 'CERRADA'),
       COALESCE(ROUND(SUM(EXTRACT(EPOCH FROM (o.fecha_cierre - o.fecha_apertura)) / 3600.0)
             FILTER (WHERE o.tipo_mantenimiento = 'Correctivo' AND o.fecha_cierre > o.fecha_apertura)::numeric, 2), 0),
       :run_id
FROM   silver.ordenes_trabajo o
JOIN   silver.activos a ON a.id_activo = o.id_activo
LEFT   JOIN silver.estaciones e ON e.estacion_id = a.ubicacion_id            -- el activo está en una estación
LEFT   JOIN LATERAL (SELECT s.id_subcuenca FROM silver.subcuencas s
                     WHERE ST_Within(e.geom, s.geom) ORDER BY s.id_subcuenca LIMIT 1) sc ON TRUE
WHERE  o.fecha_apertura::date BETWEEN :desde AND :hasta
GROUP  BY o.fecha_apertura::date, o.id_activo, a.tipo_activo, sc.id_subcuenca;
"""

SQL_GOLD_LLUVIA = """
DELETE FROM gold.lluvia_subcuenca_diaria WHERE fecha BETWEEN :desde AND :hasta;
INSERT INTO gold.lluvia_subcuenca_diaria
       (fecha, id_subcuenca, nombre, lluvia_acumulada_mm, nivel_max_m, n_estaciones, geom, _id_ejecucion)
SELECT l.ts::date, s.id_subcuenca, s.nombre,
       ROUND(SUM(l.lluvia_mm) / NULLIF(COUNT(DISTINCT e.estacion_id), 0), 1),   -- promedio por estación
       MAX(l.nivel_m), COUNT(DISTINCT e.estacion_id), s.geom, :run_id
FROM   silver.lecturas l
JOIN   silver.estaciones e ON e.estacion_id = l.estacion_id
JOIN   silver.subcuencas s ON ST_Within(e.geom, s.geom)                       -- unión espacial
WHERE  l.ts::date BETWEEN :desde AND :hasta
GROUP  BY l.ts::date, s.id_subcuenca, s.nombre, s.geom;
"""


@tarea("construir_gold")
def construir_gold(desde=None, hasta=None, **contexto):
    """Publica los dos productos Gold para el rango [desde, hasta]. En Airflow recibe la fecha lógica
    ({{ ds }}), así un backfill reprocesa solo esa fecha."""
    run_id = contexto["run_id"]
    desde = desde or contexto.get("ds")
    hasta = hasta or contexto.get("ds") or desde
    if not desde:                                           # sin fechas: todo lo que hay en Silver
        with engine.begin() as cx:
            desde, hasta = cx.execute(text("SELECT LEAST(MIN(fecha_apertura::date), (SELECT MIN(ts::date) FROM silver.lecturas)), "
                                           "GREATEST(MAX(fecha_apertura::date), (SELECT MAX(ts::date) FROM silver.lecturas)) "
                                           "FROM silver.ordenes_trabajo")).one()
    escritas = 0
    with engine.begin() as cx:
        for sql in (SQL_GOLD_DISPONIBILIDAD, SQL_GOLD_LLUVIA):
            for sentencia in [s for s in sql.split(";") if s.strip()]:
                res = cx.execute(text(sentencia), {"desde": str(desde), "hasta": str(hasta), "run_id": run_id})
                if sentencia.strip().upper().startswith("INSERT"):
                    escritas += res.rowcount
    return {"escritas": escritas, "desde": str(desde), "hasta": str(hasta)}


@tarea("reporte_calidad")
def reporte_calidad(**contexto):
    """Exporta el reporte del lote a reportes/ (CSV) y alerta si hay dimensiones en rojo o el lote se retuvo.
    En el DAG corre siempre (trigger_rule ALL_DONE), aunque la puerta de calidad haya retenido Gold."""
    run_id = contexto["run_id"]
    rep = pd.read_sql(text("SELECT dimension, reglas, total_registros, validos, pct_calidad, umbral, estado, "
                           "decision_lote, tasa_rechazo_valor FROM etl_control.reporte_calidad WHERE run_id = :r"),
                      engine, params={"r": run_id})
    if rep.empty:
        enviar_alerta(f"Lote {run_id}: no hay reporte de calidad (validar_calidad no terminó).")
        return {}
    REPORTES_DIR.mkdir(parents=True, exist_ok=True)
    archivo = REPORTES_DIR / f"reporte_calidad_{run_id.replace(':', '-').replace('+', '_')}.csv"
    rep.to_csv(archivo, index=False, encoding="utf-8")
    print(rep.to_string(index=False))
    decision = rep["decision_lote"].iloc[0]
    rojas = rep.loc[rep["estado"] == "Rojo", "dimension"].tolist()
    if decision == "Retener el lote" or rojas:
        enviar_alerta(f"Lote {run_id} · {decision}. Dimensiones en rojo: {', '.join(rojas) or 'ninguna'}. "
                      f"Reporte: {archivo.name}")
    return {"escritas": len(rep), "archivo": str(archivo)}


def alerta_falla(contexto):
    """on_failure_callback de Airflow: se llama cuando una tarea falla después de agotar sus reintentos."""
    ti = contexto.get("task_instance")
    dag = contexto.get("dag")
    enviar_alerta(f"DAG {dag.dag_id if dag else ''} · tarea {ti.task_id if ti else ''} falló · "
                  f"{contexto.get('exception')}")


# ---------------------------------------------------------------------------
# Ejecución completa fuera de Airflow (mismo orden que el DAG)
# ---------------------------------------------------------------------------
def ejecutar(desde="2026-10-01", hasta="2026-10-31", run_id=None):
    run_id = run_id or nuevo_run_id()
    print("run_id:", run_id)
    resultado = {}
    for paso in (extraer_ordenes, extraer_activos, extraer_api, extraer_geo):   # cada fuente falla por separado
        try:
            resultado[paso.__name__] = paso(run_id=run_id)
        except Exception as e:
            print(f"{paso.__name__} falló: {e}")
            resultado[paso.__name__] = f"failed: {e}"
    resultado["validar_calidad"] = validar_calidad(run_id=run_id)
    resultado["cargar_silver"] = cargar_silver(run_id=run_id)
    if lote_publicable(run_id=run_id):
        resultado["construir_gold"] = construir_gold(desde=desde, hasta=hasta, run_id=run_id)
    else:
        resultado["construir_gold"] = "omitido: lote retenido"
    resultado["reporte_calidad"] = reporte_calidad(run_id=run_id)
    with engine.begin() as cx:
        conteos = cx.execute(text("""
            SELECT (SELECT COUNT(*) FROM silver.ordenes_trabajo), (SELECT COUNT(*) FROM silver.activos),
                   (SELECT COUNT(*) FROM silver.lecturas), (SELECT COUNT(*) FROM silver.estaciones),
                   (SELECT COUNT(*) FROM silver.subcuencas), (SELECT COUNT(*) FROM gold.disponibilidad_activos_diaria),
                   (SELECT COUNT(*) FROM gold.lluvia_subcuenca_diaria)""")).one()
    print("Silver · órdenes {} · activos {} · lecturas {} · estaciones {} · subcuencas {} | "
          "Gold · disponibilidad {} · lluvia {}".format(*conteos))
    return resultado


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Pipeline HidroDatos (Bronze → Silver → Gold)")
    ap.add_argument("--desde", default="2026-10-01", help="primera fecha que se publica en Gold")
    ap.add_argument("--hasta", default="2026-10-31", help="última fecha que se publica en Gold")
    ap.add_argument("--run-id", default=None)
    a = ap.parse_args()
    ejecutar(a.desde, a.hasta, a.run_id)
