"""Curso 11 · HidroDatos · corrida completa con los datos del curso, local en Windows PowerShell (sin Colab).

Perfilado (Act. 1.3), Actividad 2.1, corridas e idempotencia (Lab. 1), calidad y cuarentena (Lab. 2),
fallas simuladas, registro de ejecuciones y linaje (Lab. 3). Escribe resultados.json y reportes/.

Se lanza con ejecutar_local.ps1, que crea la base y define estas variables:
    CURSO_DIR  carpeta «Recursos-Cuaderno de trabajo» del SharePoint del curso
    PG_URL     postgresql+psycopg2://usuario@localhost:puerto/hidrodatos
    PSQL       ruta de psql.exe (por defecto, psql en el PATH)
"""
import importlib, json, os, shutil, subprocess, sys, threading, time
from pathlib import Path
sys.stdout.reconfigure(encoding="utf-8"); sys.stderr.reconfigure(encoding="utf-8")   # consola de Windows (cp1252)

BASE = Path(__file__).resolve().parent.parent          # carpeta curso-11-etl-elt
CURSO = Path(os.environ["CURSO_DIR"])
DATOS = CURSO / "01 Datasets"
SQLDIR = CURSO / "02 Base de datos"
MOCK = DATOS / "F3_lecturas_api" / "api_lecturas_mock.py"
PY = sys.executable
PSQL = os.environ.get("PSQL", "psql")
os.environ.update({"DATOS_DIR": str(DATOS), "API_URL": "http://localhost:8000", "DISABLE_PANDERA_IMPORT_WARNING": "True",
                   "REPORTES_DIR": str(BASE / "reportes")})
os.environ.setdefault("PG_URL", "postgresql+psycopg2://postgres@localhost:5432/hidrodatos")
sys.path.insert(0, str(BASE))

import pandas as pd, geopandas as gpd, requests          # noqa: E402
from sqlalchemy import text                               # noqa: E402
import etl_hidrodatos as etl                              # noqa: E402
import validaciones_calidad as vc                         # noqa: E402

pd.set_option("display.width", 220); pd.set_option("display.max_columns", 30)
R = {}
q = lambda s, **p: pd.read_sql(text(s), etl.engine, params=p)


def titulo(t):
    print("\n" + "=" * 100 + "\n" + t + "\n" + "=" * 100, flush=True)


def api(modo, puerto):
    p = subprocess.Popen([PY, "-I", str(MOCK), "--modo", modo, "--puerto", str(puerto)],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(60):
        try:
            requests.get(f"http://localhost:{puerto}/salud", timeout=1); break
        except Exception:
            time.sleep(0.5)
    return p


def usar(api_url=None, datos=None):
    os.environ["API_URL"] = api_url or "http://localhost:8000"
    os.environ["DATOS_DIR"] = str(datos or DATOS)
    importlib.reload(etl)


def silver_ordenes():
    with etl.engine.begin() as cx:
        return tuple(cx.execute(text("SELECT COUNT(*), COUNT(DISTINCT id_orden) FROM silver.ordenes_trabajo")).one())


def correr(run_id):
    t = time.time()
    try:
        r = etl.ejecutar("2026-10-01", "2026-10-31", run_id=run_id)
    except Exception as e:
        r = {"error": f"{type(e).__name__}: {e}"}
        print("La corrida se detuvo:", r["error"])
    print(f"duración total: {time.time() - t:.1f} s")
    return r


def leidas_ordenes(run_id):
    d = q("SELECT filas_leidas FROM etl_control.auditoria_ejecucion WHERE run_id=:r AND task_id='extraer_ordenes'", r=run_id)
    return int(d.filas_leidas.iloc[-1]) if len(d) else None


def psql_archivo(archivo):
    u = etl.engine.url
    subprocess.run([PSQL, "-q", "-h", u.host or "localhost", "-p", str(u.port or 5432), "-U", u.username or "postgres", "-d", u.database, "-v", "ON_ERROR_STOP=1", "-f", archivo.name],
                   check=True, cwd=archivo.parent)


# ---------------------------------------------------------------------------
titulo("Actividad 1.3 · Perfilado de las fuentes del curso")
def perfil(df, clave):
    return {"filas": len(df), "columnas": df.shape[1], "max_pct_nulos": round(df.isna().mean().max() * 100, 1),
            "col_mas_nulos": df.isna().mean().idxmax() if df.isna().any().any() else "-",
            "duplicados_clave": int(df.duplicated(subset=clave).sum())}

ordenes = q("SELECT * FROM mant.ordenes_trabajo")
activos = pd.read_csv(DATOS / "F2_activos/activos_catalogo.csv", dtype=str)
lecturas = pd.read_csv(DATOS / "F3_lecturas_api/lecturas_api.csv", dtype=str)
est = gpd.read_file(DATOS / "F4_estaciones/estaciones.gpkg")
subc = gpd.read_file(DATOS / "F5_subcuencas/subcuencas.shp")
id_sub = [c for c in subc.columns if c.startswith("id_subcu")]
perf = {"F1": perfil(ordenes, ["id_orden"]), "F2": perfil(activos, ["id_activo"]),
        "F3": perfil(lecturas, ["estacion_id", "ts"]), "F4": perfil(est, ["estacion_id"]), "F5": perfil(subc, id_sub)}
perf["F4"]["crs"] = f"EPSG:{est.crs.to_epsg()}"
perf["F4"]["invalidas"] = int((~est.is_valid).sum())
perf["F4"]["en_00"] = int(((est.geometry.x == 0) & (est.geometry.y == 0)).sum())
perf["F5"]["crs"] = f"EPSG:{subc.crs.to_epsg()}"
perf["F5"]["invalidas"] = int((~subc.is_valid).sum())
perf["F1_estados"] = sorted(ordenes.estado.dropna().unique().tolist())
perf["F1_pct_nulos_por_col"] = (ordenes.isna().mean() * 100).round(1).to_dict()
perf["F2_columnas"] = activos.columns.tolist()
perf["F2_v2_columnas"] = pd.read_csv(DATOS / "F2_activos/activos_catalogo_v2_esquema_cambiado.csv", dtype=str, nrows=2).columns.tolist()
perf["F3_rango_ts"] = [lecturas.ts.min(), lecturas.ts.max()]
perf["F3_estaciones_distintas"] = int(lecturas.estacion_id.nunique())
R["perfilado"] = perf
print(json.dumps(perf, ensure_ascii=False, indent=1, default=str))

# ---------------------------------------------------------------------------
titulo("Actividad 2.1 · muestra_actividad_2_1.csv")
muestra = pd.read_csv(DATOS / "F3_lecturas_api/muestra_actividad_2_1.csv", dtype=str)
val, rech, fal = vc.validar(muestra, estaciones_validas=set(est.estacion_id))
print(muestra.to_string()); print(rech[["_regla", "_motivo"]].to_string())
R["act_2_1"] = {"filas": len(muestra), "validos": len(val), "rechazados": len(rech),
                "por_fila": {int(i) + 1: m for i, m in rech["_motivo"].items()}}

# ---------------------------------------------------------------------------
api_normal = api("normal", 8000)
titulo("Corrida 1 · carga inicial completa")
antes = silver_ordenes()
R["corrida_1"] = correr("c11_corrida_1")
d1 = silver_ordenes()
idem = [{"ejecucion": "1 · Carga inicial", "leidos": leidas_ordenes("c11_corrida_1"), "insertados": d1[0] - antes[0],
         "total": d1[0], "duplicados": d1[0] != d1[1]}]

titulo("Calidad de la corrida 1")
R["cuarentena_c1"] = q("SELECT regla, registros FROM quarantine.resumen_rechazos WHERE _id_ejecucion='c11_corrida_1' ORDER BY registros DESC").to_dict("records")
R["cuarentena_c1_por_regla"] = q("SELECT regla, COUNT(*) n FROM quarantine.lecturas_rechazadas WHERE _id_ejecucion='c11_corrida_1' GROUP BY 1 ORDER BY 2 DESC").to_dict("records")
R["reporte_c1"] = q("SELECT dimension, reglas, total_registros, validos, pct_calidad, umbral, estado, decision_lote, tasa_rechazo_valor FROM etl_control.reporte_calidad WHERE run_id='c11_corrida_1'").to_dict("records")
R["estaciones_rechazadas"] = q("SELECT * FROM quarantine.estaciones_rechazadas").drop(columns=["geom", "geometry"], errors="ignore").to_dict("records")
bl = q("SELECT estacion_id, ts, lluvia_mm, nivel_m, temp_c FROM bronze.lecturas_api WHERE _id_ejecucion='c11_corrida_1'")
_, _, fallas = vc.validar(bl, estaciones_validas=set(q("SELECT estacion_id FROM silver.estaciones").estacion_id))
R["fallas_por_regla_incl_advertencias"] = fallas.regla.value_counts().to_dict()
R["bronze_lecturas_c1"] = len(bl)
est_b = gpd.read_postgis("SELECT * FROM bronze.estaciones WHERE _id_ejecucion='c11_corrida_1'", etl.engine, geom_col="geometry").to_crs(32617)
sub_b = gpd.read_postgis("SELECT * FROM bronze.subcuencas WHERE _id_ejecucion='c11_corrida_1'", etl.engine, geom_col="geometry").to_crs(32617)
_, rg, _, resumen_geo = vc.validar_geometrias(est_b, sub_b)
R["geo"] = {"resumen": resumen_geo, "rechazadas": rg[[c for c in rg.columns if c in ("estacion_id", "_regla", "_motivo")]].to_dict("records")}
R["gold_c1"] = q("""SELECT (SELECT COUNT(*) FROM gold.disponibilidad_activos_diaria) disp, (SELECT COUNT(id_subcuenca) FROM gold.disponibilidad_activos_diaria) disp_con_subcuenca,
                    (SELECT COUNT(*) FROM gold.lluvia_subcuenca_diaria) lluvia, (SELECT COUNT(DISTINCT id_subcuenca) FROM gold.lluvia_subcuenca_diaria) subcuencas_con_lluvia,
                    (SELECT COUNT(*) FROM silver.lecturas) silver_lecturas, (SELECT COUNT(*) FROM silver.activos) silver_activos,
                    (SELECT COUNT(*) FROM silver.estaciones) silver_estaciones, (SELECT COUNT(*) FROM silver.subcuencas) silver_subcuencas""").to_dict("records")[0]
R["silver_estados"] = q("SELECT estado, COUNT(*) n FROM silver.ordenes_trabajo GROUP BY 1 ORDER BY 2 DESC").to_dict("records")
R["gold_lluvia_muestra"] = q("SELECT fecha, id_subcuenca, nombre, lluvia_acumulada_mm, nivel_max_m, n_estaciones FROM gold.lluvia_subcuenca_diaria ORDER BY lluvia_acumulada_mm DESC LIMIT 5").to_dict("records")
R["watermark_c1"] = q("SELECT fuente, ultimo_valor FROM etl_control.watermark").to_dict("records")
for k in ("cuarentena_c1", "cuarentena_c1_por_regla", "reporte_c1", "estaciones_rechazadas", "fallas_por_regla_incl_advertencias", "geo", "gold_c1", "silver_estados", "watermark_c1"):
    print(k, json.dumps(R[k], ensure_ascii=False, default=str))

# ---------------------------------------------------------------------------
titulo("Falla · API con error 500 (Lab. 1 y Lab. 3, ejecución 2)")
p = api("error500", 8001); usar("http://localhost:8001")
R["falla_api500"] = correr("c11_falla_api500"); p.terminate(); usar()

titulo("Falla · no existe activos_catalogo.csv (ejecución 3)")
tmp = BASE / "tmp_sin_activos"; shutil.rmtree(tmp, ignore_errors=True); shutil.copytree(DATOS, tmp)
(tmp / "F2_activos/activos_catalogo.csv").unlink()
usar(datos=tmp); R["falla_csv"] = correr("c11_falla_csv"); usar()

titulo("Corrida 2 · repetida con la misma marca de agua (ejecución 4)")
antes = silver_ordenes(); R["corrida_2"] = correr("c11_corrida_2"); d2 = silver_ordenes()
idem.append({"ejecucion": "2 · Repetida (misma marca de agua)", "leidos": leidas_ordenes("c11_corrida_2"),
             "insertados": d2[0] - antes[0], "total": d2[0], "duplicados": d2[0] != d2[1]})

titulo("Script 03 del curso y corrida 3 · incremental (ejecución 5)")
psql_archivo(SQLDIR / "03_simular_cambios_incrementales.sql")
antes = silver_ordenes(); R["corrida_3"] = correr("c11_corrida_3"); d3 = silver_ordenes()
l3 = leidas_ordenes("c11_corrida_3")
idem.append({"ejecucion": "3 · Con 10 órdenes nuevas (script 03)", "leidos": l3, "insertados": d3[0] - antes[0],
             "total": d3[0], "duplicados": d3[0] != d3[1]})
for f in idem:
    f["actualizados"] = (f["leidos"] or 0) - f["insertados"]
R["idempotencia"] = idem
print(pd.DataFrame(idem).to_string(index=False))

titulo("Falla · API lenta, 15 s por respuesta (SLA de frescura, ejecución 6)")
p = api("lento", 8004); usar("http://localhost:8004")
R["falla_lento"] = correr("c11_falla_lento"); p.terminate(); usar()
R["frescura"] = q("SELECT MAX(fecha) ultima_fecha_gold, CURRENT_DATE hoy, CURRENT_DATE - MAX(fecha) dias_atraso FROM gold.lluvia_subcuenca_diaria").to_dict("records")[0]

titulo("Falla · API intermitente (503 en la mitad de las llamadas)")
p = api("intermitente", 8005); usar("http://localhost:8005"); t = time.time()
try:
    with etl.engine.begin() as cx:
        cx.exec_driver_sql("UPDATE etl_control.watermark SET ultimo_valor = '2026-10-30' WHERE fuente = 'lecturas_api'")
    r = etl.extraer_api(run_id="c11_falla_intermitente"); R["falla_intermitente"] = {"resultado": r, "seg": round(time.time() - t, 1)}
except Exception as e:
    R["falla_intermitente"] = {"error": f"{type(e).__name__}: {e}", "seg": round(time.time() - t, 1)}
p.terminate(); usar(); print(R["falla_intermitente"])

titulo("Falla · cambio de esquema en la API (lluvia_mm → precip_mm)")
p = api("esquema", 8003); usar("http://localhost:8003")
try:
    etl.extraer_api(run_id="c11_falla_esquema"); R["falla_esquema_api"] = "sin error"
except Exception as e:
    R["falla_esquema_api"] = f"{type(e).__name__}: {e}"
R["falla_esquema_api_bronze"] = int(q("SELECT COUNT(*) n FROM bronze.lecturas_api WHERE _id_ejecucion='c11_falla_esquema'").n[0])
p.terminate(); usar(); print(R["falla_esquema_api"], R["falla_esquema_api_bronze"])

titulo("Falla · cambio de esquema en F2 (activos_catalogo_v2_esquema_cambiado.csv)")
tmp2 = BASE / "tmp_activos_v2"; shutil.rmtree(tmp2, ignore_errors=True); shutil.copytree(DATOS, tmp2)
shutil.copy(tmp2 / "F2_activos/activos_catalogo_v2_esquema_cambiado.csv", tmp2 / "F2_activos/activos_catalogo.csv")
usar(datos=tmp2)
try:
    r = etl.extraer_activos(run_id="c11_falla_esquema_f2"); R["falla_esquema_f2"] = f"sin error: {r}"
except Exception as e:
    R["falla_esquema_f2"] = f"{type(e).__name__}: {e}"
usar(); print(R["falla_esquema_f2"])

titulo("Falla · lote con 30 % de lluvias negativas")
with etl.engine.begin() as cx:
    cx.exec_driver_sql("UPDATE etl_control.watermark SET ultimo_valor = '1900-01-01' WHERE fuente = 'lecturas_api'")
p = api("negativos", 8002); usar("http://localhost:8002")
etl.extraer_api(run_id="c11_falla_negativos"); etl.extraer_geo(run_id="c11_falla_negativos")
etl.validar_calidad(run_id="c11_falla_negativos")
R["negativos_publicable"] = bool(etl.lote_publicable(run_id="c11_falla_negativos"))
R["negativos_reporte"] = q("SELECT dimension, total_registros, validos, pct_calidad, estado, decision_lote, tasa_rechazo_valor FROM etl_control.reporte_calidad WHERE run_id='c11_falla_negativos'").to_dict("records")
p.terminate(); usar()
with etl.engine.begin() as cx:                          # la marca de agua vuelve a donde la dejó la última corrida buena
    cx.exec_driver_sql("UPDATE etl_control.watermark SET ultimo_valor = (SELECT MAX(ts) FROM silver.lecturas WHERE ts <= now()) WHERE fuente = 'lecturas_api'")
print(R["negativos_publicable"], json.dumps(R["negativos_reporte"], ensure_ascii=False, default=str))

titulo("Falla · se cae la conexión durante la carga a Silver")
IDS = "(100001,100002,100003,100004,100005)"
wm_ord = lambda: str(q("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente='ordenes_trabajo'").ultimo_valor[0])
silver_5 = lambda: q(f"SELECT id_orden, estado, updated_at FROM silver.ordenes_trabajo WHERE id_orden IN {IDS} ORDER BY 1")

with etl.engine.begin() as cx:                        # 5 órdenes cambian en el origen (después de la marca de agua)
    cx.execute(text(f"UPDATE mant.ordenes_trabajo SET updated_at = now(), costo = costo + 1 WHERE id_orden IN {IDS}"))
r_ext = etl.extraer_ordenes(run_id="c11_caida")
wm_antes, s_antes = wm_ord(), silver_5()

bloqueo = etl.engine.connect(); tx = bloqueo.begin()
bloqueo.execute(text("LOCK TABLE silver.activos IN ACCESS EXCLUSIVE MODE"))   # la carga queda a medias, esperando
error = {}
def cargar():
    try:
        etl.cargar_silver(run_id="c11_caida")
    except Exception as e:
        error["e"] = f"{type(e).__name__}: {str(e).splitlines()[0]}"
h = threading.Thread(target=cargar, daemon=True); h.start(); time.sleep(4)
with etl.engine.begin() as cx:                        # se corta la conexión de la carga
    pid = cx.execute(text("SELECT pid FROM pg_stat_activity WHERE datname='hidrodatos' AND wait_event_type='Lock' AND query ILIKE :p"),
                     {"p": "%silver.activos%"}).scalar()
    cx.execute(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
h.join(10); tx.rollback(); bloqueo.close()
wm_caida, s_caida = wm_ord(), silver_5()

r_rep = etl.cargar_silver(run_id="c11_caida")         # se relanza la carga
wm_final, s_final = wm_ord(), silver_5()
tot = tuple(etl.engine.connect().execute(text("SELECT COUNT(*), COUNT(DISTINCT id_orden) FROM silver.ordenes_trabajo")).one())
res = {"ordenes_leidas": r_ext["leidas"], "pid_cortado": int(pid), "error": error.get("e"),
       "watermark_antes": wm_antes, "watermark_tras_caida": wm_caida, "watermark_tras_reintento": wm_final,
       "silver_igual_tras_caida": s_antes.equals(s_caida), "updated_at_antes": s_antes.updated_at.astype(str).tolist(),
       "updated_at_tras_reintento": s_final.updated_at.astype(str).tolist(), "reintento": r_rep, "total_y_distintos": tot}
R["caida_conexion"] = res
print(json.dumps(res, ensure_ascii=False, default=str))
api_normal.terminate()

# ---------------------------------------------------------------------------
titulo("Registro de ejecuciones y auditoría")
reg = q("""SELECT run_id, MIN(inicio) inicio, ROUND(EXTRACT(EPOCH FROM MAX(fin) - MIN(inicio))::numeric, 1) seg,
                  SUM(filas_leidas) leidas, SUM(filas_escritas) escritas, SUM(filas_rechazadas) rechazadas,
                  CASE WHEN bool_or(estado='failed') THEN 'failed' ELSE 'success' END estado,
                  COALESCE(string_agg(CASE WHEN estado='failed' THEN task_id || ': ' || LEFT(mensaje_error, 160) END, ' | '), '') errores
           FROM etl_control.auditoria_ejecucion GROUP BY run_id ORDER BY MIN(inicio)""")
R["registro"] = reg.to_dict("records")
R["auditoria_c1"] = q("SELECT task_id, estado, filas_leidas, filas_escritas, filas_rechazadas, ROUND(EXTRACT(EPOCH FROM fin-inicio)::numeric,1) seg FROM etl_control.auditoria_ejecucion WHERE run_id='c11_corrida_1' ORDER BY id").to_dict("records")
print(reg.to_string(index=False))
R["linaje"] = q("""SELECT g._id_ejecucion, COUNT(*) filas_gold,
                          (SELECT COUNT(*) FROM bronze.lecturas_api b WHERE b._id_ejecucion = g._id_ejecucion) filas_bronze
                   FROM gold.lluvia_subcuenca_diaria g GROUP BY 1""").to_dict("records")
print(R["linaje"])
(BASE / "resultados.json").write_text(json.dumps(R, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
print("\nListo: resultados.json")
