# Curso 11 · Procesos Avanzados ETL y ELT

Pipeline del caso HidroDatos, de las fuentes a los productos Gold, con calidad de datos, orquestación y auditoría.

## Archivos

- [hidrodatos_curso11.ipynb](hidrodatos_curso11.ipynb): notebook para Google Colab con el pipeline completo.
- [cuaderno_curso11_completado.pdf](cuaderno_curso11_completado.pdf): cuaderno de trabajo con las respuestas.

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
| **No. 1 · Pipeline ETL/ELT multifuente** (20 %) | Código en Git | Este repositorio: notebook, sección 4 |
| | Diagrama de flujo y mapeo de transformaciones | Cuaderno, págs. 9 y 10 |
| | Tabla de idempotencia y simulación de errores | Cuaderno, pág. 11 · notebook, secciones 4.1 y 7 |
| | Capturas de las tablas Bronze, Silver y Gold | Notebook, sección 4 (salidas al ejecutarlo en Colab) |
| **No. 2 · Validación y calidad de datos** (20 %) | Matriz de reglas | Cuaderno, pág. 14 |
| | Código de validación | Notebook, sección 5 |
| | Tabla de cuarentena y validaciones geoespaciales | Cuaderno, pág. 15 · notebook, sección 5.2 |
| | Reporte de calidad con la decisión sobre el lote | Cuaderno, pág. 16 · notebook, sección 5.2 |

### Pendiente de subir

El notebook importa estos archivos, que van en esta misma carpeta:

- `etl_hidrodatos.py` (pipeline Bronze → Silver → Gold)
- `validaciones_calidad.py` (reglas de calidad y cuarentena)
- `dags/hidrodatos_diario.py` (DAG de Airflow)
- `sql/` (estructura de la base y scripts de cambios incrementales)
- `pruebas/generar_datos_prueba.py` (datos de prueba)

## Cómo abrirlo en Colab

En Colab, elige **Archivo → Abrir cuaderno → GitHub** y pega la dirección de este repositorio.

> La contraseña `postgres` que aparece en el notebook es solo la de la base temporal que se crea dentro de Colab. No es una credencial real.
