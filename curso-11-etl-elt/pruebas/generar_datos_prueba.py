"""
Genera datos de prueba con la misma forma que los del curso (F1 a F5), con errores sembrados a propósito,
para correr el notebook sin la carpeta de recursos.  Datos ficticios.

    python pruebas/generar_datos_prueba.py datos_prueba

Crea:  F1_ordenes_trabajo/ordenes_trabajo.csv   61 918 órdenes de octubre de 2026 (estados escritos de varias formas)
       F2_activos/activos_catalogo.csv          1 500 activos + 20 duplicados
       F2_activos/activos_catalogo_v2_esquema_cambiado.csv
       F3_lecturas_api/lecturas_api.csv         40 estaciones × 96 lecturas × 3 días + errores
       F3_lecturas_api/muestra_actividad_2_1.csv  8 lecturas de la Actividad 2.1
       F4_estaciones/estaciones.gpkg            40 estaciones en EPSG:32617 (una fuera de la cuenca, una en (0,0))
       F5_subcuencas/subcuencas.shp             12 subcuencas en EPSG:4326 (una geometría inválida)
"""
import sys
from datetime import datetime, timedelta
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
from shapely.geometry import Point, Polygon

SEMILLA = 11
N_ORDENES = 61_918
N_ACTIVOS = 1_500
N_ESTACIONES = 40
DIAS = pd.date_range("2026-10-01", periods=3, freq="D")


def subcuencas():
    """12 celdas de 4 × 3 sobre la cuenca (lon −80,0 a −79,6; lat 9,0 a 9,3). SC-07 es un «moño» inválido."""
    filas, w, h = [], 0.1, 0.1
    for k in range(12):
        x0, y0 = -80.0 + (k % 4) * w, 9.0 + (k // 4) * h
        if k == 6:
            geom = Polygon([(x0, y0), (x0 + w, y0 + h), (x0 + w, y0), (x0, y0 + h)])   # se cruza a sí misma
        else:
            geom = Polygon([(x0, y0), (x0 + w, y0), (x0 + w, y0 + h), (x0, y0 + h)])
        filas.append({"id_subcuenca": f"SC-{k + 1:02d}", "nombre": f"Subcuenca {k + 1:02d}",
                      "cod_cuenca": "CHCP", "geometry": geom, "_x0": x0, "_y0": y0})
    gdf = gpd.GeoDataFrame(filas, crs=4326)
    gdf["area_km2"] = gdf.geometry.make_valid().to_crs(32617).area.div(1e6).round(2)
    return gdf


def estaciones(sub, rng):
    puntos = []
    for n in range(1, N_ESTACIONES + 1):
        celda = sub.iloc[(n - 1) % 12]
        x = celda._x0 + 0.1 * (0.25 + rng.uniform(-0.04, 0.04))        # cuarto izquierdo de la celda
        y = celda._y0 + 0.1 * (0.5 + rng.uniform(-0.08, 0.08))
        puntos.append(Point(x, y))
    est = gpd.GeoDataFrame({
        "estacion_id": [f"EST-{n:03d}" for n in range(1, N_ESTACIONES + 1)],
        "nombre": [f"Estación {n:03d}" for n in range(1, N_ESTACIONES + 1)],
        "tipo": rng.choice(["Pluviométrica", "Hidrométrica", "Meteorológica"], N_ESTACIONES),
        "elevacion_m": rng.uniform(20, 400, N_ESTACIONES).round(1),
        "activa": True,
    }, geometry=puntos, crs=4326).to_crs(32617)
    est.loc[est.estacion_id == "EST-031", "geometry"] = gpd.GeoSeries([Point(-79.30, 9.15)], crs=4326).to_crs(32617).iloc[0]
    est.loc[est.estacion_id == "EST-040", "geometry"] = Point(0, 0)                # error de captura
    return est


def ordenes(rng):
    ids = np.arange(100_001, 100_001 + N_ORDENES)
    apertura = pd.Timestamp("2026-10-01") + pd.to_timedelta(rng.uniform(0, 31 * 86400, N_ORDENES), unit="s")
    duracion = pd.to_timedelta(rng.gamma(2.0, 5.0, N_ORDENES) * 3600, unit="s")
    estado_base = rng.choice(["CERRADA", "EN PROCESO", "ABIERTA"], N_ORDENES, p=[0.86, 0.08, 0.06])
    variantes = {"CERRADA": ["CERRADA", "Cerrada", "cerrado", "CERRADO "],
                 "EN PROCESO": ["EN PROCESO", "En proceso", "EN_PROCESO"],
                 "ABIERTA": ["ABIERTA", "abierta", "Abierto"]}
    estado = [rng.choice(variantes[e]) for e in estado_base]
    cierre = pd.Series(apertura + duracion).where(estado_base == "CERRADA")
    tipo = rng.choice(["Correctivo", "Preventivo", "Inspección"], N_ORDENES, p=[0.4, 0.4, 0.2])
    actualizado = cierre.fillna(pd.Series(apertura)) + pd.to_timedelta(rng.uniform(60, 7200, N_ORDENES), unit="s")
    return pd.DataFrame({
        "id_orden": ids,
        "id_activo": [f"ACT-{n:04d}" for n in rng.integers(1, N_ACTIVOS + 1, N_ORDENES)],
        "fecha_apertura": pd.Series(apertura).dt.strftime("%Y-%m-%d %H:%M:%S"),
        "fecha_cierre": cierre.dt.strftime("%Y-%m-%d %H:%M:%S"),
        "estado": estado,
        "tipo_mantenimiento": tipo,
        "costo": np.where(estado_base == "CERRADA", rng.uniform(150, 2500, N_ORDENES).round(2), np.nan),
        "descripcion": [f"{t} de rutina" for t in tipo],
        "updated_at": actualizado.dt.strftime("%Y-%m-%d %H:%M:%S"),
    })


def activos(rng):
    tipos = ["Bomba", "Compuerta", "Válvula", "Generador", "Tablero eléctrico"]
    df = pd.DataFrame({
        "id_activo": [f"ACT-{n:04d}" for n in range(1, N_ACTIVOS + 1)],
        "tipo": rng.choice(tipos, N_ACTIVOS),
        "ubicacion_id": [f"EST-{n:03d}" for n in rng.integers(1, N_ESTACIONES + 1, N_ACTIVOS)],
        "fecha_instalacion": [f"{y}-{m:02d}-{d:02d}" for y, m, d in zip(rng.integers(2000, 2024, N_ACTIVOS),
                                                                        rng.integers(1, 13, N_ACTIVOS),
                                                                        rng.integers(1, 29, N_ACTIVOS))],
        "criticidad": rng.choice(["Alta", "Media", "Baja"], N_ACTIVOS, p=[0.2, 0.6, 0.2]),
    })
    df.insert(1, "nombre", [f"{t} {u[4:]}-{i[4:]}" for t, u, i in zip(df.tipo, df.ubicacion_id, df.id_activo)])
    df = pd.concat([df, df.sample(20, random_state=SEMILLA)]).sample(frac=1, random_state=SEMILLA)   # 20 duplicados
    v2 = df.drop_duplicates("id_activo").rename(columns={"id_activo": "codigo_activo", "tipo": "tipo_activo"})
    return df, v2


def lecturas(rng):
    filas = []
    for n in range(1, N_ESTACIONES + 1):
        nivel = rng.uniform(1.0, 3.0)
        for ts in pd.date_range(DIAS[0], DIAS[-1] + timedelta(hours=23, minutes=45), freq="15min"):
            nivel = min(max(nivel + rng.normal(0, 0.02), 0.2), 14)
            lluvia = 0.0 if rng.random() < 0.8 else round(rng.gamma(1.2, 2.5), 1)
            filas.append([f"EST-{n:03d}", ts.strftime("%Y-%m-%dT%H:%M:%S"), f"{lluvia:.1f}", f"{nivel:.2f}",
                          f"{rng.uniform(22, 31):.1f}"])
    df = pd.DataFrame(filas, columns=["estacion_id", "ts", "lluvia_mm", "nivel_m", "temp_c"])
    # Estación que no existe en el catálogo (EST-041): un día de lecturas
    extra = df[(df.estacion_id == "EST-001") & df.ts.str.startswith("2026-10-02")].copy()
    extra["estacion_id"] = "EST-041"
    df = pd.concat([df, extra], ignore_index=True)

    idx = rng.permutation(df.index[df.estacion_id != "EST-041"])
    pos = iter(idx)
    for _ in range(15):
        df.at[next(pos), "lluvia_mm"] = ""                                          # R4 · lluvia vacía
    for _ in range(12):
        df.at[next(pos), "lluvia_mm"] = f"{-rng.uniform(0.5, 6):.1f}"                # R1 · negativa
    for _ in range(5):
        df.at[next(pos), "lluvia_mm"] = f"{rng.uniform(250, 600):.1f}"               # R1 · imposible
    for _ in range(5):
        i = next(pos)
        t = datetime.strptime(df.at[i, "ts"], "%Y-%m-%dT%H:%M:%S")
        df.at[i, "ts"] = f"{t:%d/%m/%Y} {t.hour}:{t:%M}"                             # R5 · fecha no ISO
    for _ in range(3):
        df.at[next(pos), "lluvia_mm"] = "7,5"                                       # R5 · coma decimal
    for k in range(2):
        df.at[next(pos), "ts"] = f"2027-01-15T{9 + k:02d}:00:00"                      # R6 · fecha futura
    for _ in range(4):
        df.at[next(pos), "temp_c"] = rng.choice(["85.0", "5.0", "48.5", "-2.0"])     # R8 · advertencia
    for _ in range(2):
        df.at[next(pos), "nivel_m"] = "9.50"                                        # R10 · salto de nivel
    dup = df.loc[rng.choice(idx[200:], 10, replace=False)]                           # R3 · duplicados exactos
    return pd.concat([df, dup], ignore_index=True).sample(frac=1, random_state=SEMILLA)


MUESTRA_2_1 = """n,estacion_id,ts,lluvia_mm,nivel_m,temp_c
1,EST-014,2026-10-03 08:00,12.4,3.21,27.5
2,EST-014,2026-10-03 08:00,12.4,3.21,27.5
3,EST-022,2026-10-03 08:15,-4.0,2.95,26.9
4,EST-031,2026-10-03 08:15,,1.88,28.1
5,EST-099,2026-10-03 08:30,0.0,2.10,27.0
6,EST-007,2027-01-15 09:00,3.2,2.40,26.4
7,EST-018,03/10/2026 8:45,"7,5",2.77,27.3
8,EST-025,2026-10-03 08:45,512.0,2.60,85.0
"""


def main(destino):
    rng = np.random.default_rng(SEMILLA)
    d = Path(destino)
    for sub_dir in ["F1_ordenes_trabajo", "F2_activos", "F3_lecturas_api", "F4_estaciones", "F5_subcuencas"]:
        (d / sub_dir).mkdir(parents=True, exist_ok=True)

    ordenes(rng).to_csv(d / "F1_ordenes_trabajo" / "ordenes_trabajo.csv", index=False)
    cat, cat_v2 = activos(rng)
    cat.to_csv(d / "F2_activos" / "activos_catalogo.csv", index=False)
    cat_v2.to_csv(d / "F2_activos" / "activos_catalogo_v2_esquema_cambiado.csv", index=False)
    lect = lecturas(rng)
    lect.to_csv(d / "F3_lecturas_api" / "lecturas_api.csv", index=False)
    (d / "F3_lecturas_api" / "muestra_actividad_2_1.csv").write_text(MUESTRA_2_1, encoding="utf-8")

    sub = subcuencas()
    est = estaciones(sub, rng)
    est.to_file(d / "F4_estaciones" / "estaciones.gpkg", driver="GPKG")
    sub.drop(columns=["_x0", "_y0"]).to_file(d / "F5_subcuencas" / "subcuencas.shp")
    print(f"Datos de prueba en {d}: {N_ORDENES} órdenes · {len(cat)} filas de activos · {len(lect)} lecturas · "
          f"{len(est)} estaciones · {len(sub)} subcuencas")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "datos_prueba")
