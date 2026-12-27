# Capturas de la corrida local (Windows PowerShell, datos del curso)

Corrida del 26 de diciembre de 2026 con [ejecutar_local.ps1](../ejecutar_local.ps1), PostgreSQL 16 + PostGIS y los datos del curso. Cada imagen muestra un comando (psql o Python) y su salida real, en el estilo de la consola. Las rutas locales aparecen abreviadas (`C:\...`).

| # | Captura | Qué muestra | Laboratorio |
|---|---|---|---|
| 1 | [Perfilado de las fuentes](01_perfilado_fuentes.jpg) | F1 a F5: filas, % de nulos, duplicados en la clave, CRS, geometrías inválidas y estaciones en (0,0); los 10 valores distintos de `estado` en F1 | Actividad 1.3 |
| 2 | [Corrida completa y Gold de lluvia](02_corrida_completa_y_gold_lluvia.jpg) | Tareas de `c11_corrida_1` con filas leídas, escritas y rechazadas, y los 10 días más lluviosos de `gold.lluvia_subcuenca_diaria` | No. 1 |
| 3 | [Gold de disponibilidad de activos](03_gold_disponibilidad_activos.jpg) | `gold.disponibilidad_activos_diaria` por fecha: activos, órdenes abiertas y cerradas y horas fuera de servicio | No. 1 |
| 4 | [Mapa de lluvia por subcuenca](04_mapa_lluvia_por_subcuenca.jpg) | Lluvia acumulada de octubre por subcuenca (Gold) con las 38 estaciones de Silver, en EPSG:32617 | No. 1 |
| 5 | [Simulación de errores](05_simulacion_errores_lab1.jpg) | API con error 500 (3 intentos, lote retenido) y catálogo de activos inexistente, registrados como `failed` en la auditoría | No. 1 |
| 6 | [Actividad 2.1](06_actividad_2_1_y_reporte_calidad.jpg) | Muestra de 8 lecturas validada con Pandera: 1 válida y 7 rechazadas con su regla y motivo | No. 2 |
| 7 | [Reporte de calidad y cuarentena](07_reporte_calidad_y_cuarentena.jpg) | Semáforo por dimensión, decisión «Publicar con advertencia» y los 3 426 rechazos por regla | No. 2 |
| 8 | [Validación geoespacial](08_validacion_geoespacial.jpg) | R9: EST-038 fuera de la cuenca y EST-040 en (0,0); capas de Silver en SRID 32617 sin geometrías inválidas | No. 2 |
| 9 | [Auditoría y métricas](09_auditoria_y_metricas.jpg) | Las 11 ejecuciones por `run_id`: tareas, duración, filas y estado | No. 3 |
| 10 | [Linaje y fallas](10_linaje_y_fallas_lab3.jpg) | Filas por `_id_ejecucion` en Bronze, Silver y Gold, y el lote con 30 % de lluvias negativas retenido (rangos 69,98 %) | No. 3 |
| 11 | [Prueba de idempotencia](11_prueba_idempotencia.jpg) | Órdenes leídas en las corridas 1, 2 y 3 (61 918, 0 y 35) y 61 928 filas en Silver sin duplicados | No. 1 |

En la captura 1, F1 tiene 61 928 órdenes porque el perfilado se tomó al final, después del script 03 del curso; antes de ese script eran 61 918, como dice el cuaderno.
