# Diplomado Profesional en Ingeniería de Datos con énfasis en SIG

Trabajos de **Iris De Gracia** en el diplomado de la USMA (Universidad Católica Santa María La Antigua), en el programa de la Academia de Talento del Canal de Panamá.

Todos los cursos usan el mismo caso práctico, **HidroDatos**, sobre la operación de la cuenca del Canal:

| Fuente | Qué contiene | Formato |
|---|---|---|
| F1 | Órdenes de trabajo de mantenimiento | PostgreSQL |
| F2 | Catálogo de activos | CSV |
| F3 | Lecturas de 40 estaciones hidrometeorológicas | API REST |
| F4 | Estaciones | GeoPackage (EPSG:32617) |
| F5 | Subcuencas | Shapefile (EPSG:4326) |

Los datos pasan por una arquitectura **Bronze → Silver → Gold** y terminan en dos productos: `gold.lluvia_subcuenca_diaria` y `gold.disponibilidad_activos_diaria`.

## Cursos

| Curso | Tema | Contenido |
|---|---|---|
| [Curso 10](curso-10-gobierno-de-datos/) | Gobierno de Datos y Arquitectura de Información (políticas, linaje y seguridad) | Cuaderno de trabajo completado |
| [Curso 11](curso-11-etl-elt/) | Procesos Avanzados ETL y ELT | Cuaderno de trabajo completado y pipeline con corrida local en PowerShell |

## Herramientas

Python (pandas, GeoPandas, SQLAlchemy), PostgreSQL con PostGIS, Apache Airflow y Windows PowerShell.
