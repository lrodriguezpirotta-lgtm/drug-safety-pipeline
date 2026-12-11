# drug-safety-pipeline

Pipeline de datos que trae los reportes de eventos adversos de medicamentos que publica la FDA de Estados Unidos, los transforma y los deja listos para analizar. Cada reporte es un caso: una persona a la que le pasó algo mientras tomaba uno o más medicamentos.
Corre todos los días orquestado por Airflow, procesa un día por corrida y tiene cargados tres meses de historia, de julio a septiembre de 2026: unos 350.000 reportes.

## Arquitectura

Los datos pasan por tres capas:
- Bronze: los reportes tal como vienen de la API, guardados en archivos Parquet, uno por día.
- Silver: tres tablas en DuckDB, reportes, medicamentos y reacciones, con los datos desarmados, limpios y con sus tipos correctos.
- Gold: tres vistas en SQL listas para consumir: reportes por día, sustancias más reportadas y reacciones más reportadas.

Airflow corre el pipeline todos los días en ese orden: bronze, silver y gold. Todo se levanta con Docker.
API openFDA → bronze (Parquet) → silver (DuckDB) → gold (vistas SQL)

Necesitás tener instalados Git, Docker Desktop y uv, y Docker Desktop abierto.

