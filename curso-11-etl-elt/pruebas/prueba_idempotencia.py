"""
Prueba de idempotencia del Laboratorio No. 1 (tabla del cuaderno). Requiere la base recién creada y F1 cargada.

    python pruebas/prueba_idempotencia.py sql/03_simular_cambios_incrementales_equivalente.sql

Ejecución 1 · carga inicial · Ejecución 2 · repetida con la misma marca de agua ·
Ejecución 3 · después del script 03 (10 órdenes nuevas y 25 cerradas). En las tres: ¿hay duplicados?
"""
import os
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd                      # noqa: E402
from sqlalchemy import text              # noqa: E402

import etl_hidrodatos as etl             # noqa: E402


def conteos():
    with etl.engine.begin() as cx:
        return cx.execute(text("SELECT COUNT(*), COUNT(DISTINCT id_orden) FROM silver.ordenes_trabajo")).one()


def corrida(nombre, run_id):
    total_antes, _ = conteos()
    r = etl.extraer_ordenes(run_id=run_id)
    etl.cargar_silver(run_id=run_id)
    total, distintos = conteos()
    insertados = total - total_antes
    return {"Ejecución": nombre, "Registros leídos": r["leidas"], "Insertados": insertados,
            "Actualizados": r["leidas"] - insertados, "Total en destino": total,
            "¿Duplicados?": "No" if total == distintos else "Sí"}


def correr_sql(archivo):
    u = urlparse(etl.PG_URL.replace("postgresql+psycopg2", "postgresql"))
    env = dict(os.environ, PGPASSWORD=u.password or "")
    subprocess.run(["psql", "-q", "-h", u.hostname or "localhost", "-p", str(u.port or 5432), "-U", u.username,
                    "-d", u.path.lstrip("/"), "-f", archivo], check=True, env=env)


if __name__ == "__main__":
    script_03 = sys.argv[1] if len(sys.argv) > 1 else str(Path(__file__).resolve().parents[1] /
                                                          "sql" / "03_simular_cambios_incrementales_equivalente.sql")
    filas = [corrida("1 · Carga inicial", "idempotencia_1"),
             corrida("2 · Repetida (misma marca de agua)", "idempotencia_2")]
    correr_sql(script_03)
    filas.append(corrida("3 · Con 10 órdenes nuevas", "idempotencia_3"))
    print(pd.DataFrame(filas).to_string(index=False))
