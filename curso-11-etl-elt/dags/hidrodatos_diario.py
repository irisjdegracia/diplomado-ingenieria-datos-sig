"""
DAG hidrodatos_diario · Laboratorio No. 3 · Caso HidroDatos (Curso 11)
Participante: Iris De Gracia · parte del DAG de referencia del curso, con estos ajustes:

  1. Se agrega extraer_activos (F2), que el DAG de referencia no incluye.
  2. Zona horaria America/Panama: sin ella, "0 5 * * *" correría a las 05:00 UTC (00:00 en Panamá).
  3. Puerta de calidad decidir_publicacion (ShortCircuitOperator) antes de Gold; reporte_calidad con
     trigger_rule ALL_DONE para que el reporte y la alerta salgan aunque se retenga el lote.
  4. construir_gold recibe la fecha lógica ({{ ds }}): un backfill reprocesa solo esa fecha.
  5. max_active_runs = 1, espera máxima de 30 min entre reintentos y tiempo máximo por tarea.

Funciona con Apache Airflow 2.4+ y 3.x. Copie esta carpeta junto con etl_hidrodatos.py y
validaciones_calidad.py a la carpeta de DAGs (o agregue la carpeta del curso al PYTHONPATH).
"""
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG

try:                                                   # Airflow 3
    from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
except ImportError:                                    # Airflow 2
    from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.utils.trigger_rule import TriggerRule

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))    # carpeta con etl_hidrodatos.py
from etl_hidrodatos import (alerta_falla, cargar_silver, construir_gold, decidir_publicacion,  # noqa: E402
                            extraer_activos, extraer_api, extraer_geo, extraer_ordenes,
                            reporte_calidad, validar_calidad)

default_args = {
    "owner": "equipo_datos (Iris De Gracia)",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": alerta_falla,
}

# tarea: (reintentos, espera entre reintentos, tiempo máximo)
POLITICAS = {
    "extraer_ordenes": (3, 5, 15),
    "extraer_activos": (2, 2, 5),
    "extraer_api": (3, 5, 15),
    "extraer_geo": (2, 5, 10),
    "validar_calidad": (1, 2, 15),
    "cargar_silver": (3, 5, 20),
    "construir_gold": (3, 5, 20),
    "reporte_calidad": (2, 2, 5),
}


def politica(nombre):
    reintentos, espera, maximo = POLITICAS[nombre]
    return {"retries": reintentos, "retry_delay": timedelta(minutes=espera),
            "execution_timeout": timedelta(minutes=maximo)}


with DAG(
    dag_id="hidrodatos_diario",
    description="Pipeline Bronze → Silver → Gold del caso HidroDatos, con puerta de calidad",
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Panama"),
    schedule="0 5 * * *",                  # todos los días a las 05:00, hora de Panamá
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["curso11", "etl", "hidrodatos"],
) as dag:
    extracciones = [PythonOperator(task_id=f.__name__, python_callable=f, **politica(f.__name__))
                    for f in (extraer_ordenes, extraer_activos, extraer_api, extraer_geo)]

    # ALL_DONE: si una fuente falla (p. ej., la API), las demás siguen hasta Silver; esa fuente queda
    # failed en la auditoría, su marca de agua no se mueve y la siguiente corrida recupera el hueco.
    t_validar = PythonOperator(task_id="validar_calidad", python_callable=validar_calidad,
                               trigger_rule=TriggerRule.ALL_DONE, **politica("validar_calidad"))
    t_silver = PythonOperator(task_id="cargar_silver", python_callable=cargar_silver,
                              **politica("cargar_silver"))
    t_puerta = ShortCircuitOperator(task_id="decidir_publicacion", python_callable=decidir_publicacion,
                                    ignore_downstream_trigger_rules=False)   # solo salta construir_gold
    t_gold = PythonOperator(task_id="construir_gold", python_callable=construir_gold,
                            op_kwargs={"desde": "{{ ds }}", "hasta": "{{ ds }}"}, **politica("construir_gold"))
    t_reporte = PythonOperator(task_id="reporte_calidad", python_callable=reporte_calidad,
                               trigger_rule=TriggerRule.ALL_DONE, **politica("reporte_calidad"))

    extracciones >> t_validar >> t_silver >> t_puerta >> t_gold >> t_reporte
