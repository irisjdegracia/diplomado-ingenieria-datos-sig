# Curso 11 · Procesos Avanzados ETL y ELT

Pipeline del caso HidroDatos, de las fuentes a los productos Gold, con calidad de datos, orquestación y auditoría.

## Archivos

| Archivo | Qué contiene |
|---|---|
| [hidrodatos_curso11.ipynb](hidrodatos_curso11.ipynb) | Notebook para Google Colab que corre todo y muestra las evidencias |
| [cuaderno_curso11_completado.pdf](cuaderno_curso11_completado.pdf) | Cuaderno de trabajo con las respuestas |
| [etl_hidrodatos.py](etl_hidrodatos.py) | Pipeline: extracción F1–F5, Bronze, Silver (UPSERT), Gold, auditoría, puerta de calidad y alertas |
| [validaciones_calidad.py](validaciones_calidad.py) | Reglas R1–R10 con Pandera, validación geoespacial, reporte por dimensión y decisión sobre el lote |
| [dags/hidrodatos_diario.py](dags/hidrodatos_diario.py) | DAG de Airflow diario (05:00, hora de Panamá) con reintentos y puerta de calidad |
| [sql/](sql) | Estructura de la base, simulación de cambios en F1 y tablas que agregó el equipo |
| [pruebas/](pruebas) | Datos de prueba, API mínima de lecturas y prueba de idempotencia |
| [requirements.txt](requirements.txt) · [.env.ejemplo](.env.ejemplo) | Dependencias y variables de configuración |

El código parte del código base del curso y completa las partes que dejaban los laboratorios.

## Qué hace el notebook

1. Instala PostgreSQL y PostGIS dentro de Colab y crea la base `hidrodatos`.
2. Perfila las fuentes F1 a F5.
3. Corre el pipeline en el mismo orden que el DAG de Airflow: extracción, validación, cuarentena y carga en Bronze, Silver y Gold.
4. Simula errores: la API responde 500, cambia el esquema y llega un lote con lecturas negativas.
5. Muestra el reporte de calidad, el registro de ejecuciones y el linaje por `_id_ejecucion`.
6. Prueba la idempotencia: correr dos veces no duplica datos.

## Evidencias de los laboratorios

Facilitador: Samuel Díaz Correa.

| Laboratorio | Evidencia que pide el cuaderno | Dónde está |
|---|---|---|
| **No. 1 · Pipeline ETL/ELT multifuente** (20 %) | Código en Git | [etl_hidrodatos.py](etl_hidrodatos.py), [sql/](sql) · notebook, sección 4 |
| | Diagrama de flujo y mapeo de transformaciones | Cuaderno, págs. 9 y 10 |
| | Tabla de idempotencia y simulación de errores | Cuaderno, pág. 11 · capturas [5](capturas/05_simulacion_errores_lab1.jpg) y [11](capturas/11_prueba_idempotencia.jpg) |
| | Capturas de las tablas Bronze, Silver y Gold | Capturas [2](capturas/02_corrida_completa_y_gold_lluvia.jpg), [3](capturas/03_gold_disponibilidad_activos.jpg), [4](capturas/04_mapa_lluvia_por_subcuenca.jpg) y [10](capturas/10_linaje_y_fallas_lab3.jpg) |
| **No. 2 · Validación y calidad de datos** (20 %) | Matriz de reglas | Cuaderno, pág. 14 |
| | Código de validación | [validaciones_calidad.py](validaciones_calidad.py) · notebook, sección 5 |
| | Tabla de cuarentena y validaciones geoespaciales | Cuaderno, pág. 15 · capturas [7](capturas/07_reporte_calidad_y_cuarentena.jpg) y [8](capturas/08_validacion_geoespacial.jpg) |
| | Reporte de calidad con la decisión sobre el lote | Cuaderno, pág. 16 · capturas [6](capturas/06_actividad_2_1_y_reporte_calidad.jpg) y [7](capturas/07_reporte_calidad_y_cuarentena.jpg) |
| **No. 3 · Orquestación y monitoreo** (20 %) | DAG, reintentos, auditoría y alertas | [dags/hidrodatos_diario.py](dags/hidrodatos_diario.py) · cuaderno, págs. 19–21 · capturas [9](capturas/09_auditoria_y_metricas.jpg) y [10](capturas/10_linaje_y_fallas_lab3.jpg) |

Las [capturas](capturas) son de la ejecución completa del notebook en Google Colab con los datos de prueba (19 de diciembre de 2026). Con los datos del curso las cifras cambian.

## Cómo ejecutarlo

**En Colab (recomendado).** [![Abrir en Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/irisjdegracia/diplomado-ingenieria-datos-sig/blob/main/curso-11-etl-elt/hidrodatos_curso11.ipynb) y elija **Entorno de ejecución → Ejecutar todas**. El notebook baja el código de este repositorio y genera datos de prueba con errores sembrados; no necesita Drive. Para usar la carpeta del curso, cópiela a Drive y ponga `USAR_DRIVE = True` en la primera celda.

**En una computadora con PostgreSQL y PostGIS:**

```bash
pip install -r requirements.txt
cp .env.ejemplo .env                                   # y ajuste PG_URL, API_URL y DATOS_DIR
psql -d hidrodatos -f sql/01_crear_base_hidrodatos_equivalente.sql
psql -d hidrodatos -f sql/05_complementos_equipo.sql
python pruebas/generar_datos_prueba.py datos_prueba    # solo si no tiene los datos del curso
python pruebas/api_mock_minima.py datos_prueba/F3_lecturas_api/lecturas_api.csv 8000 normal &
python etl_hidrodatos.py --desde 2026-10-01 --hasta 2026-10-31
python validaciones_calidad.py                         # Actividad 2.1: 1 válido y 7 rechazados
```

Antes de la primera corrida hay que cargar `mant.ordenes_trabajo` con el CSV de F1 (`\copy`, como en la sección 2 del notebook).

**Con Airflow:** copie `dags/hidrodatos_diario.py`, `etl_hidrodatos.py` y `validaciones_calidad.py` a la carpeta de DAGs y defina `PG_URL`, `API_URL` y `DATOS_DIR` en el entorno del worker.

## Cómo abrirlo en Colab

En Colab, elige **Archivo → Abrir cuaderno → GitHub** y pega la dirección de este repositorio.

> La contraseña `postgres` que aparece en el notebook es solo la de la base temporal que se crea dentro de Colab. No es una credencial real.
