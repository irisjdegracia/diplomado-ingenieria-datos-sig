"""
validaciones_calidad.py · Laboratorio No. 2 · Caso HidroDatos (Curso 11)
Participante: Iris De Gracia

Reglas de calidad de las lecturas hidrometeorológicas (F3) y de las capas geoespaciales (F4 y F5),
según la matriz de reglas del cuaderno de trabajo:

    R1  lluvia_mm entre 0 y 200 mm .............................. crítica    → cuarentena
    R2  geometría de subcuencas válida ............................ crítica    → se repara (make_valid)
    R3  sin duplicados por estacion_id + ts (se conserva el 1.º) .. crítica    → cuarentena
    R4  lluvia_mm no nula ......................................... crítica    → cuarentena
    R5  ts en ISO 8601 y números con punto decimal ................ crítica    → cuarentena
    R6  ts no futura y en múltiplos de 15 min ..................... crítica    → cuarentena
    R7  estacion_id con patrón EST-### y existente en el catálogo . crítica    → cuarentena
    R8  temp_c entre 10 y 45 °C ................................... advertencia → pasa a Silver y se registra
    R9  estación dentro de la cuenca (50 m) y no en (0,0) ......... crítica    → estación a cuarentena
    R10 nivel_m entre 0 y 15 m y salto ≤ 0,5 m entre lecturas ..... advertencia → pasa a Silver y se registra

El esquema Pandera (construir_esquema) se valida con lazy=True para recoger todas las fallas en una pasada.
Uso directo (Actividad 2.1):  python validaciones_calidad.py   →  1 válido y 7 rechazados
"""
import os
from pathlib import Path

import pandas as pd

try:                                   # Pandera ≥ 0.24 recomienda este import
    import pandera.pandas as pa
except ImportError:                    # versiones anteriores
    import pandera as pa
from pandera import Check, Column
from pandera.errors import SchemaErrors

# ---------------------------------------------------------------------------
# Parámetros de la matriz de reglas
# ---------------------------------------------------------------------------
PATRON_ESTACION = r"^EST-\d{3}$"
LLUVIA_MIN, LLUVIA_MAX = 0, 200        # mm en 15 min (límite físico)
NIVEL_MIN, NIVEL_MAX = 0, 15           # m
SALTO_NIVEL_MAX = 0.5                  # m entre lecturas consecutivas de una estación
TEMP_MIN, TEMP_MAX = 10, 45            # °C
TOLERANCIA_CUENCA_M = 50               # m alrededor de la cuenca
CRS_TRABAJO = 32617
COLUMNAS_LECTURAS = ["estacion_id", "ts", "lluvia_mm", "nivel_m", "temp_c"]
NULOS_TEXTO = {"", "nan", "none", "null", "nat"}

REGLAS = {
    "R1": ("Rango", "lluvia_mm fuera de 0–200 mm", "critica"),
    "R3": ("Unicidad", "lectura duplicada (estacion_id + ts)", "critica"),
    "R4": ("Completitud", "lluvia_mm vacía", "critica"),
    "R5": ("Formato", "fecha o número con formato inválido", "critica"),
    "R6": ("Oportunidad", "fecha futura o fuera de los múltiplos de 15 min", "critica"),
    "R7": ("Integridad referencial", "estación inexistente en el catálogo", "critica"),
    "R8": ("Rango", "temp_c fuera de 10–45 °C", "advertencia"),
    "R10": ("Rango / consistencia", "nivel_m fuera de 0–15 m o salto mayor a 0,5 m", "advertencia"),
}
# Orden en que se asigna la regla principal de un registro rechazado
PRIORIDAD_CRITICAS = ["R5", "R4", "R3", "R7", "R6", "R1"]
ESTACIONES_POR_DEFECTO = {f"EST-{n:03d}" for n in range(1, 41)}


# ---------------------------------------------------------------------------
# Lecturas (F3)
# ---------------------------------------------------------------------------
def _es_nulo(serie):
    return serie.isna() | serie.astype(str).str.strip().str.lower().isin(NULOS_TEXTO)


def preparar_tipos(df):
    """Convierte el texto crudo de Bronze a tipos de dato. Lo que no se pueda convertir queda vacío
    (NaT/NaN) y la regla R5 lo marca como formato inválido."""
    df = df.copy()
    for c in COLUMNAS_LECTURAS:
        if c not in df.columns:
            df[c] = None
    df["estacion_id"] = df["estacion_id"].where(~_es_nulo(df["estacion_id"])).astype("object").str.strip()
    ts_txt = df["ts"].where(~_es_nulo(df["ts"])).astype("object")
    # ISO 8601 con «T» o con espacio, con o sin segundos; dd/mm/aaaa y otros formatos quedan vacíos (R5)
    ts = pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns]")
    for formato in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M"):
        falta = ts.isna() & ts_txt.notna()
        if falta.any():
            ts[falta] = pd.to_datetime(ts_txt[falta], errors="coerce", format=formato)
    df["ts"] = ts
    for c in ["lluvia_mm", "nivel_m", "temp_c"]:
        df[c] = pd.to_numeric(df[c].where(~_es_nulo(df[c])), errors="coerce").astype(float)
    return df


def construir_esquema(estaciones_validas=None, ahora=None):
    """Esquema Pandera de las reglas por valor (R1, R6, R7, R8 y R10). Las reglas que necesitan comparar
    filas o el texto original (R3, R4, R5 y el salto de nivel) se calculan aparte, en validar()."""
    estaciones_validas = sorted(estaciones_validas or ESTACIONES_POR_DEFECTO)
    ahora = ahora or pd.Timestamp.now()
    return pa.DataFrameSchema(
        {
            "estacion_id": Column(str, [Check.str_matches(PATRON_ESTACION),
                                        Check.isin(estaciones_validas)], nullable=True),        # R7
            "ts": Column("datetime64[ns]", [
                Check.le(ahora),                                                                 # R6 no futura
                Check(lambda s: (s.dt.minute % 15 == 0) & (s.dt.second == 0), name="multiplo_15_min"),
            ], nullable=True, coerce=True),
            "lluvia_mm": Column(float, Check.in_range(LLUVIA_MIN, LLUVIA_MAX), nullable=True),  # R1
            "nivel_m": Column(float, Check.in_range(NIVEL_MIN, NIVEL_MAX), nullable=True),      # R10
            "temp_c": Column(float, Check.in_range(TEMP_MIN, TEMP_MAX), nullable=True),         # R8
        },
        coerce=False,
        strict=False,
    )


REGLA_POR_COLUMNA = {"estacion_id": "R7", "ts": "R6", "lluvia_mm": "R1", "nivel_m": "R10", "temp_c": "R8"}


def validar(df_bronze, estaciones_validas=None, ahora=None):
    """Aplica R1 y R3–R8 y R10 a las lecturas crudas.

    Devuelve (validos, rechazados, fallas):
      validos     lecturas tipadas que pasan a Silver (las advertencias R8 y R10 pasan)
      rechazados  filas originales de Bronze con _regla (principal) y _motivo (todas las fallas)
      fallas      una fila por (índice, regla) incumplida, incluidas las advertencias
    """
    df_bronze = df_bronze.reset_index(drop=True)
    df = preparar_tipos(df_bronze)
    marcas = {}

    # R4 · completitud: lluvia vacía en origen
    marcas["R4"] = _es_nulo(df_bronze.get("lluvia_mm", pd.Series(index=df.index, dtype=object)))
    # R5 · formato: ts vacía o no convertible a ISO 8601, o números que no se pudieron convertir ("7,5")
    r5 = df["ts"].isna()
    for c in ["lluvia_mm", "nivel_m", "temp_c"]:
        if c in df_bronze.columns:
            r5 |= ~_es_nulo(df_bronze[c]) & df[c].isna()
    marcas["R5"] = r5
    # R3 · unicidad: estacion_id + ts, se conserva el primero
    clave_ok = df["estacion_id"].notna() & df["ts"].notna()
    marcas["R3"] = clave_ok & df.duplicated(subset=["estacion_id", "ts"], keep="first")

    # R1, R6, R7, R8 y R10 con Pandera (lazy=True: todas las fallas de una vez)
    for r in ["R1", "R6", "R7", "R8", "R10"]:
        marcas[r] = pd.Series(False, index=df.index)
    try:
        if len(df):
            construir_esquema(estaciones_validas, ahora).validate(df[COLUMNAS_LECTURAS], lazy=True)
    except SchemaErrors as err:
        fc = err.failure_cases.dropna(subset=["index"])
        for col, regla in REGLA_POR_COLUMNA.items():
            idx = fc.loc[fc["column"] == col, "index"].astype(int).unique()
            marcas[regla].loc[marcas[regla].index.isin(idx)] = True

    # R10 · salto de nivel mayor a 0,5 m entre lecturas consecutivas de la misma estación
    orden = df[clave_ok].sort_values(["estacion_id", "ts"])
    salto = orden.groupby("estacion_id")["nivel_m"].diff().abs() > SALTO_NIVEL_MAX
    marcas["R10"] |= salto.reindex(df.index, fill_value=False)

    fallas = pd.DataFrame({r: m.astype(bool) for r, m in marcas.items()})
    criticas = fallas[PRIORIDAD_CRITICAS].any(axis=1)

    rechazados = df_bronze[criticas].copy()
    if len(rechazados):
        rechazados["_regla"] = fallas.loc[criticas, PRIORIDAD_CRITICAS].idxmax(axis=1)
        rechazados["_motivo"] = fallas.loc[criticas].apply(
            lambda f: "; ".join(f"{r}: {REGLAS[r][1]}" for r in REGLAS if f.get(r, False)), axis=1)
    else:
        rechazados["_regla"], rechazados["_motivo"] = [], []

    validos = df.loc[~criticas, COLUMNAS_LECTURAS].copy()
    filas = [(i, r) for r in fallas.columns for i in fallas.index[fallas[r]]]
    larga = pd.DataFrame(filas, columns=["index", "regla"])
    return validos, rechazados, larga


# ---------------------------------------------------------------------------
# Capas geoespaciales (F4 estaciones y F5 subcuencas) · R2 y R9
# ---------------------------------------------------------------------------
def _a_multipoligono(g):
    from shapely.geometry import MultiPolygon, Polygon
    if g is None or g.is_empty:
        return g
    if isinstance(g, MultiPolygon):
        return g
    if isinstance(g, Polygon):
        return MultiPolygon([g])
    partes = []                                   # GeometryCollection que deja make_valid
    for p in getattr(g, "geoms", []):
        if isinstance(p, Polygon):
            partes.append(p)
        elif isinstance(p, MultiPolygon):
            partes.extend(p.geoms)
    return MultiPolygon(partes) if partes else g


def _columna(gdf, *prefijos):
    for c in gdf.columns:
        if any(c.lower().startswith(p) for p in prefijos):
            return c
    return None


def validar_geometrias(estaciones, subcuencas, tolerancia_m=TOLERANCIA_CUENCA_M):
    """R2 y R9. Devuelve (estaciones_validas, estaciones_rechazadas, subcuencas_validas, resumen).
    Las salidas quedan en EPSG:32617 y con columnas normalizadas para Silver."""
    est, sub = estaciones.copy(), subcuencas.copy()
    resumen = {"crs_f4": est.crs.to_epsg() if est.crs else None,
               "crs_f5": sub.crs.to_epsg() if sub.crs else None}

    # R9 (a) · estación vacía o en (0,0): se mira en las coordenadas originales
    en_cero = est.geometry.is_empty | est.geometry.isna() | ((est.geometry.x == 0) & (est.geometry.y == 0))

    # R2 · subcuencas inválidas: se reparan y se pasan a MultiPolygon
    invalidas = ~sub.geometry.is_valid
    resumen["subcuencas_reparadas"] = int(invalidas.sum())
    sub.loc[invalidas, sub.geometry.name] = sub.geometry[invalidas].make_valid()
    sub[sub.geometry.name] = sub.geometry.apply(_a_multipoligono)

    # Reproyección a EPSG:32617 (F4 ya viene así; F5 viene en 4326)
    est = est.to_crs(CRS_TRABAJO) if est.crs and est.crs.to_epsg() != CRS_TRABAJO else est
    sub = sub.to_crs(CRS_TRABAJO) if sub.crs and sub.crs.to_epsg() != CRS_TRABAJO else sub

    # R9 (b) · estación dentro de la cuenca con 50 m de tolerancia
    union = sub.geometry.union_all() if hasattr(sub.geometry, "union_all") else sub.geometry.unary_union
    fuera = ~en_cero & ~est.geometry.within(union.buffer(tolerancia_m))

    # Solapes entre subcuencas (advertencia): pares con intersección mayor a 100 m²
    solapes = 0
    for i in range(len(sub)):
        for j in range(i + 1, len(sub)):
            a, b = sub.geometry.iloc[i], sub.geometry.iloc[j]
            if a.intersects(b) and a.intersection(b).area > 100:
                solapes += 1
    resumen["pares_subcuencas_solapadas"] = solapes

    col_est = _columna(est, "estacion_id", "estacion", "id_estac") or est.columns[0]
    rech = est[en_cero | fuera].copy()
    rech["estacion_id"] = rech[col_est]
    rech["_regla"] = "R9"
    rech["_motivo"] = ["estación en (0,0) o sin geometría" if c else "estación fuera de la cuenca (50 m)"
                       for c in en_cero[en_cero | fuera]]
    resumen["estaciones_en_00"] = rech.loc[rech["_motivo"].str.contains("0,0"), "estacion_id"].tolist()
    resumen["estaciones_fuera_cuenca"] = rech.loc[rech["_motivo"].str.contains("fuera"), "estacion_id"].tolist()

    # Columnas normalizadas para Silver
    import geopandas as gpd
    ok = est[~(en_cero | fuera)]
    est_ok = gpd.GeoDataFrame({
        "estacion_id": ok[col_est].astype(str),
        "nombre": ok[_columna(ok, "nombre")] if _columna(ok, "nombre") else None,
        "tipo": ok[_columna(ok, "tipo")] if _columna(ok, "tipo") else None,
        "elevacion_m": pd.to_numeric(ok[_columna(ok, "elev")], errors="coerce") if _columna(ok, "elev") else None,
        "activa": (ok[_columna(ok, "activ")].astype(str).str.strip().str.lower()
                   .isin(["true", "1", "t", "si", "sí", "s", "yes"]) if _columna(ok, "activ") else True),
    }, geometry=ok.geometry.values, crs=CRS_TRABAJO).rename_geometry("geom")

    col_id = _columna(sub, "id_subcu") or sub.columns[0]
    area = pd.to_numeric(sub[_columna(sub, "area")], errors="coerce") if _columna(sub, "area") else sub.geometry.area / 1e6
    sub_ok = gpd.GeoDataFrame({
        "id_subcuenca": sub[col_id].astype(str),
        "nombre": sub[_columna(sub, "nombre")] if _columna(sub, "nombre") else None,
        "cod_cuenca": sub[_columna(sub, "cod_cu")].astype(str) if _columna(sub, "cod_cu") else None,
        "area_km2": area.round(2),
    }, geometry=sub.geometry.values, crs=CRS_TRABAJO).rename_geometry("geom")

    total = len(est) + len(sub)
    resumen["total_capas"] = total
    resumen["validas_capas"] = total - len(rech) - resumen["subcuencas_reparadas"]
    return est_ok, rech[["estacion_id", "_regla", "_motivo"]], sub_ok, resumen


# ---------------------------------------------------------------------------
# Reporte de calidad por dimensión y decisión sobre el lote
# ---------------------------------------------------------------------------
DIMENSIONES = [
    # dimensión, reglas, umbral (%), texto del umbral
    ("Completitud", "R4 (lluvia no nula)", 98.0, "≥ 98 %"),
    ("Unicidad", "R3 (estacion_id + ts)", 100.0, "100 %"),
    ("Validez de rangos", "R1, R8", 99.0, "≥ 99 %"),
    ("Validez de formato", "R5", 99.0, "≥ 99 %"),
    ("Integridad referencial", "R7", 100.0, "100 %"),
    ("Oportunidad (frescura)", "R6 y retraso < 2 h", 100.0, "< 2 h"),
    ("Validez geoespacial", "R2, R9", 100.0, "100 %"),
]
DIMENSIONES_CRITICAS = {"Completitud", "Validez de rangos", "Validez de formato"}
UMBRAL_RECHAZO_VALOR = 5.0             # % · contrato de datos (Actividad 2.2)


def estado_semaforo(pct, umbral):
    if pct >= umbral:
        return "Verde"
    return "Amarillo" if pct >= umbral - 2 else "Rojo"


def reporte_dimensiones(validos_tipados, fallas, total, geo_resumen=None):
    """Indicadores por dimensión: % calidad = válidos ÷ total × 100, con semáforo
    (verde si cumple el umbral; amarillo hasta 2 puntos por debajo; rojo en otro caso)."""
    def validos_de(*reglas):
        return total - fallas.loc[fallas["regla"].isin(reglas), "index"].nunique()

    # Oportunidad: estaciones cuya última lectura llega con menos de 2 h de retraso respecto del lote
    if len(validos_tipados):
        ultima = validos_tipados.groupby("estacion_id")["ts"].max()
        tot_op, val_op = len(ultima), int((ultima >= ultima.max() - pd.Timedelta(hours=2)).sum())
    else:
        tot_op, val_op = 0, 0
    geo = geo_resumen or {"total_capas": 0, "validas_capas": 0}

    filas = []
    for dim, reglas, umbral, txt in DIMENSIONES:
        if dim == "Completitud":
            t, v = total, validos_de("R4")
        elif dim == "Unicidad":
            t, v = total, validos_de("R3")
        elif dim == "Validez de rangos":
            t, v = total, validos_de("R1", "R8")
        elif dim == "Validez de formato":
            t, v = total, validos_de("R5")
        elif dim == "Integridad referencial":
            t, v = total, validos_de("R7")
        elif dim == "Oportunidad (frescura)":
            t, v = tot_op, val_op
        else:
            t, v = geo["total_capas"], geo["validas_capas"]
        pct = round(100 * v / t, 2) if t else 0.0
        filas.append({"dimension": dim, "reglas": reglas, "total_registros": int(t), "validos": int(v),
                      "pct_calidad": pct, "umbral": txt, "estado": estado_semaforo(pct, umbral)})
    return pd.DataFrame(filas)


def decidir_lote(reporte, fallas, total):
    """Publicar en Gold / Publicar con advertencia / Retener el lote.
    Se retiene si una dimensión crítica (completitud, rangos, formato) está en rojo o si la tasa de
    rechazo por error de valor (R1, R4, R5) supera el 5 % del contrato."""
    error_valor = fallas.loc[fallas["regla"].isin(["R1", "R4", "R5"]), "index"].nunique()
    tasa = round(100 * error_valor / total, 2) if total else 100.0
    criticas_rojas = reporte[reporte["dimension"].isin(DIMENSIONES_CRITICAS) & (reporte["estado"] == "Rojo")]
    if total == 0 or len(criticas_rojas) or tasa > UMBRAL_RECHAZO_VALOR:
        return "Retener el lote", tasa
    if (reporte["estado"] != "Verde").any():
        return "Publicar con advertencia", tasa
    return "Publicar en Gold", tasa


# ---------------------------------------------------------------------------
# Actividad 2.1 · muestra de 8 lecturas (resultado esperado: 1 válido y 7 rechazados)
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    datos = Path(os.environ.get("DATOS_DIR", "../01_datasets"))
    archivo = datos / "F3_lecturas_api" / "muestra_actividad_2_1.csv"
    muestra = pd.read_csv(archivo, dtype=str, keep_default_na=False).drop(columns="n")
    muestra["ts"] = muestra["ts"].str.replace(" ", "T") + ":00"
    v, r, f = validar(muestra)
    print(f"Válidos: {len(v)} · Rechazados: {len(r)}")
    print(r[["estacion_id", "ts", "lluvia_mm", "temp_c", "_regla", "_motivo"]].to_string())
