# Curso 11 · Procesos Avanzados ETL y ELT

Pipeline del caso HidroDatos, de las fuentes a los productos Gold, con calidad de datos, orquestación y auditoría. Corre local en Windows PowerShell con los datos del curso.

## Archivos

| Archivo | Qué contiene |
|---|---|
| [ejecutar_local.ps1](ejecutar_local.ps1) | Corrida completa en PowerShell: crea la base, levanta la API del curso y corre todo |
| [cuaderno_curso11_completado.pdf](cuaderno_curso11_completado.pdf) | Cuaderno de trabajo con las respuestas y las cifras de la corrida con los datos del curso |
| [etl_hidrodatos.py](etl_hidrodatos.py) | Pipeline: extracción F1–F5, Bronze, Silver (UPSERT), Gold, auditoría, puerta de calidad y alertas |
| [validaciones_calidad.py](validaciones_calidad.py) | Reglas R1–R10 con Pandera, validación geoespacial, reporte por dimensión y decisión sobre el lote |
| [dags/hidrodatos_diario.py](dags/hidrodatos_diario.py) | DAG de Airflow diario (05:00, hora de Panamá) con reintentos y puerta de calidad |
| [sql/](sql) | Estructura de la base, simulación de cambios en F1 y tablas que agregó el equipo |
| [pruebas/corrida_completa.py](pruebas/corrida_completa.py) | Perfilado, corridas, idempotencia, Actividad 2.1, calidad, fallas simuladas, registro y linaje |
| [pruebas/](pruebas) | Además: datos de prueba, API mínima y prueba de idempotencia, para practicar sin los datos del curso |
| [requirements.txt](requirements.txt) · [.env.ejemplo](.env.ejemplo) | Dependencias y variables de configuración |
| [hidrodatos_curso11.ipynb](hidrodatos_curso11.ipynb) | Versión anterior para Google Colab, con datos de prueba. Se conserva como referencia; en la ACP no se usa Colab |

El código parte del código base del curso y completa las partes que dejaban los laboratorios.

## Cómo ejecutarlo en Windows PowerShell

Requisitos: PostgreSQL 14 o superior con PostGIS, Python 3.10 o superior y la carpeta **Recursos-Cuaderno de trabajo** del SharePoint del curso.

```powershell
pip install -r requirements.txt
```

```powershell
.\ejecutar_local.ps1 -Recursos 'C:\ruta\Recursos-Cuaderno de trabajo'
```

Parámetros opcionales: `-Psql` (ruta de `psql.exe`), `-Python`, `-Puerto` (5432 por defecto) y `-Usuario` (postgres). Si la base pide contraseña, póngala en la variable `PGPASSWORD` de la sesión; no se guarda en el repositorio.

El script:

1. Borra y crea la base `hidrodatos` con los scripts 01 y 02 del curso (61 918 órdenes) y el script 05 del equipo.
2. Perfila F1 a F5 (Actividad 1.3) y valida la muestra de la Actividad 2.1.
3. Levanta la API simulada del curso (`api_lecturas_mock.py`) y corre el pipeline en el mismo orden que el DAG.
4. Prueba la idempotencia: carga inicial, repetida y después del script 03 del curso.
5. Simula siete fallas: API con error 500, archivo de activos inexistente, API lenta, API intermitente, cambio de esquema en la API y en F2, lote con 30 % de lluvias negativas y caída de la conexión a mitad de la carga a Silver.
6. Deja `resultados.json`, los reportes de calidad en `reportes/` y todo en la base para consultarlo.

**Con Airflow:** copie `dags/hidrodatos_diario.py`, `etl_hidrodatos.py` y `validaciones_calidad.py` a la carpeta de DAGs y defina `PG_URL`, `API_URL` y `DATOS_DIR` en el entorno del worker.

## Resultados con los datos del curso

Corrida local en Windows PowerShell el 26 de diciembre de 2026.

**Perfilado (Actividad 1.3)**

| Fuente | Filas | % nulos (máx.) | Duplicados en la clave | CRS / geometrías |
|---|---|---|---|---|
| F1 Órdenes | 61 918 | 12,9 (fecha_cierre) | 0 | — |
| F2 Activos | 1 560 | 0,0 | 60 (45 exactos) | — |
| F3 Lecturas | 53 962 | 0,4 (lluvia_mm) | 250 | — |
| F4 Estaciones | 40 | 0,0 | 0 | EPSG:32617 · 1 en (0,0) |
| F5 Subcuencas | 12 | 0,0 | 0 | EPSG:4326 · 1 inválida |

**Actividad 2.1:** 1 lectura válida y 7 rechazadas, una regla por fila.

**Idempotencia (Laboratorio 1)**

| Ejecución | Leídos | Insertados | Actualizados | Total en Silver | ¿Duplicados? |
|---|---|---|---|---|---|
| 1 · Carga inicial | 61 918 | 61 918 | 0 | 61 918 | No |
| 2 · Repetida, misma marca de agua | 0 | 0 | 0 | 61 918 | No |
| 3 · Después del script 03 | 35 | 10 | 25 | 61 928 | No |

**Calidad del lote (Laboratorio 2):** 53 962 lecturas, 50 536 válidas y 3 426 a cuarentena. Rechazo por error de valor: 0,74 %. Decisión: **publicar con advertencia**.

| Dimensión | % calidad | Estado |
|---|---|---|
| Completitud | 99,63 % | Verde |
| Unicidad | 99,54 % | Amarillo |
| Rangos | 99,68 % | Verde |
| Formato | 99,93 % | Verde |
| Integridad referencial | 94,82 % | Rojo |
| Oportunidad | 100 % | Verde |
| Geoespacial | 94,23 % | Rojo |

Validación geoespacial: 1 subcuenca reparada con `make_valid`, EST-038 fuera de la cuenca, EST-040 en (0,0) y 2 pares de subcuencas solapadas.

**Fallas simuladas (Laboratorios 1 y 3)**

| Falla | Qué pasó |
|---|---|
| API con error 500 | 3 intentos (5 y 10 s de espera), tarea `failed`, Gold retenido; la marca de agua no se movió |
| Falta `activos_catalogo.csv` | `FileNotFoundError` en F2; las demás fuentes siguieron |
| API lenta (15 s por respuesta) | 3 intentos por `ReadTimeout`, corrida `failed` y alerta de frescura |
| API intermitente | Los reintentos la sacaron adelante |
| Cambio de esquema en la API y en F2 | Detectado antes de escribir en Bronze |
| 30 % de lluvias negativas | Rangos 69,98 % en rojo, rechazo 30,34 %: lote retenido |
| Caída de la conexión en la carga a Silver | Rollback; Silver y marca de agua sin cambios; al relanzar entraron las 5 órdenes sin duplicados |

## Evidencias de los laboratorios

Facilitador: Samuel Díaz Correa.

| Laboratorio | Evidencia que pide el cuaderno | Dónde está |
|---|---|---|
| **No. 1 · Pipeline ETL/ELT multifuente** (20 %) | Código en Git | [etl_hidrodatos.py](etl_hidrodatos.py), [sql/](sql), [ejecutar_local.ps1](ejecutar_local.ps1) |
| | Diagrama de flujo y mapeo de transformaciones | Cuaderno, págs. 9 y 10 |
| | Tabla de idempotencia y simulación de errores | Cuaderno, pág. 11 · sección anterior |
| | Tablas Bronze, Silver y Gold | Base `hidrodatos` tras la corrida local · `resultados.json` |
| **No. 2 · Validación y calidad de datos** (20 %) | Matriz de reglas | Cuaderno, pág. 14 |
| | Código de validación | [validaciones_calidad.py](validaciones_calidad.py) |
| | Tabla de cuarentena y validaciones geoespaciales | Cuaderno, pág. 15 · `quarantine.lecturas_rechazadas` |
| | Reporte de calidad con la decisión sobre el lote | Cuaderno, pág. 16 · `reportes/` |
| **No. 3 · Orquestación y monitoreo** (20 %) | DAG, reintentos, auditoría y alertas | [dags/hidrodatos_diario.py](dags/hidrodatos_diario.py) · cuaderno, págs. 19–21 · `etl_control.auditoria_ejecucion` |

Las [capturas](capturas) son de la versión anterior en Google Colab con datos de prueba (19 de diciembre de 2026). Las cifras válidas son las de esta página y del cuaderno, que salen de la corrida local con los datos del curso.
