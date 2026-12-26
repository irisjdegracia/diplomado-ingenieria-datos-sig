# Capturas de la versión anterior (Google Colab, datos de prueba)

> Estas capturas son de la primera versión, que corría en Google Colab con datos de prueba. En la ACP no se usa Colab: la corrida vigente es local en Windows PowerShell con los datos del curso ([ejecutar_local.ps1](../ejecutar_local.ps1)), y sus cifras están en el [README del curso](../README.md) y en el cuaderno. Las cifras de estas capturas no coinciden con las del cuaderno.

Ejecución completa del notebook [hidrodatos_curso11.ipynb](../hidrodatos_curso11.ipynb) en Google Colab el 19 de diciembre de 2026, con los datos de prueba (`pruebas/generar_datos_prueba.py`). Las 21 celdas de código terminaron sin errores.

| # | Captura | Qué muestra | Laboratorio |
|---|---|---|---|
| 1 | [Perfilado de las fuentes](01_perfilado_fuentes.jpg) | F1 a F5: filas, nulos, duplicados, CRS, patrón de carga y destino en Bronze | Actividad 1.3 |
| 2 | [Corrida completa y Gold de lluvia](02_corrida_completa_y_gold_lluvia.jpg) | `corrida_1`: reporte por dimensión, decisión sobre el lote, conteos de Silver y Gold, y `gold.lluvia_subcuenca_diaria` | No. 1 |
| 3 | [Gold de disponibilidad de activos](03_gold_disponibilidad_activos.jpg) | `gold.disponibilidad_activos_diaria` por fecha | No. 1 |
| 4 | [Mapa de lluvia por subcuenca](04_mapa_lluvia_por_subcuenca.jpg) | Lluvia acumulada por subcuenca con las estaciones de Silver (EPSG:32617) | No. 1 |
| 5 | [Simulación de errores](05_simulacion_errores_lab1.jpg) | API con error 500 (3 reintentos) y catálogo inexistente, registrados como `failed` en la auditoría | No. 1 |
| 6 | [Actividad 2.1 y reporte de calidad](06_actividad_2_1_y_reporte_calidad.jpg) | Muestra de 8 lecturas: 1 válida y 7 rechazadas con su regla | No. 2 |
| 7 | [Reporte de calidad y cuarentena](07_reporte_calidad_y_cuarentena.jpg) | Semáforo por dimensión, decisión «Publicar con advertencia» y rechazos por regla | No. 2 |
| 8 | [Validación geoespacial](08_validacion_geoespacial.jpg) | R2 y R9: 1 subcuenca reparada, EST-031 fuera de la cuenca y EST-040 en (0,0) | No. 2 |
| 9 | [Auditoría y métricas](09_auditoria_y_metricas.jpg) | Registro de ejecuciones por `run_id` y métricas de observabilidad con sus umbrales | No. 3 |
| 10 | [Linaje y fallas](10_linaje_y_fallas_lab3.jpg) | Filas por `_id_ejecucion` en Bronze, Silver y Gold; lote con 30 % de negativas retenido y cambio de esquema detectado | No. 3 |
| 11 | [Prueba de idempotencia](11_prueba_idempotencia.jpg) | Carga inicial, repetida y con el script 03: sin duplicados | No. 1 |
