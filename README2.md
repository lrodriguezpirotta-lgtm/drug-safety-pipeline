# drug-safety-pipeline

Pipeline de datos que trae los reportes de eventos adversos de medicamentos que publica la FDA de Estados Unidos, los transforma y los deja listos para analizar. Cada reporte es un caso: una persona a la que le pasó algo mientras tomaba uno o más medicamentos.
Corre todos los días orquestado por Airflow, procesa un día por corrida y tiene cargados tres meses de historia, de julio a septiembre de 2026: unos 350.000 reportes.

## Arquitectura

Los datos pasan por tres capas:
- Bronze: los reportes tal como vienen de la API, guardados en archivos Parquet, uno por día.
- Silver: tres tablas en DuckDB, reportes, medicamentos y reacciones, con los datos desarmados, limpios y con sus tipos correctos. Los reportes con problemas van a una tabla de cuarentena.
- Gold: tres vistas en SQL listas para consumir: reportes por día, sustancias más reportadas y reacciones más reportadas.

Airflow corre el pipeline todos los días en ese orden: bronze, silver y gold. Todo se levanta con Docker.
```API openFDA → bronze (Parquet) → silver (DuckDB) → gold (vistas SQL)```

## Cómo correrlo
Necesitás tener instalados Git, Docker Desktop y uv, y Docker Desktop abierto.

**1.** Abrí una terminal, puede ser la de VS Code, y cloná el repo pegando esto en la terminal:

```
git clone https://github.com/lrodriguezpirotta-lgtm/drug-safety-pipeline.git
cd drug-safety-pipeline
```

La primer línea baja el proyecto de GitHub a tu máquina. La segunda te mete adentro de la carpeta que se creó: todos los comandos que siguen se corren desde ahí.

**2.** Creá el archivo `.env` copiando la plantilla que ya hay, que se llama `.env.example`, con el siguiente comando:

Este comando copia la plantilla y la renombra a .env

```
cp .env.example .env
```
Completá las dos claves:

- `FERNET_KEY`: una clave propia para Airflow. La genera corriendo el siguiente mensaje en la terminal:

```
python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```
Copia el resultado y pegalo en el archivo

- `OPENFDA_API_KEY`: una key de openFDA. Es gratis y se pide en https://open.fda.gov/apis/authentication/. Si preferís, te paso la mía por privado.

**3.** Levantá Airflow:

```
docker compose up airflow-init
docker compose up -d
```

El primero inicializa la base de Airflow y crea el usuario. El segundo levanta todo en segundo plano. Pegalo y correlo en la terminal

**4.** Una vez que hayas levantado Docker, entrá a http://localhost:8080, con usuario y contraseña `airflow`.

**5.** Para activar el DAG `drug_safety_pipeline` : botón de play, **Backfill**, del 1 de julio al 30 de septiembre de 2026, con **Missing Runs**. Tarda alrededor de una hora. Si querés probar con un solo día, usá **Single Run** con la fecha que quieras.

**6.** Los datos quedan en `data/warehouse.duckdb`. Las vistas de gold se consultan con SQL, por ejemplo `SELECT * FROM gold_reportes_por_dia`.

**Tests y linting**, sin Docker:

```
uv sync
uv run pytest
uv run ruff check .
```

**Atajos con make.** Si tenés `make` instalado, los comandos más usados tienen atajo:

| Comando | Qué hace |
|---|---|
| `make install` | Instala las dependencias |
| `make test` | Corre los tests |
| `make lint` | Corre ruff |
| `make init` | Inicializa Airflow |
| `make up` | Levanta Airflow |
| `make down` | Apaga Airflow |




## Qué hace cada archivo
## Decisiones de diseño
### La fuente: openFDA
### Bronze
### Silver
### Gold
### Orquestación
## Calidad de datos
## Tests, CI y herramientas
## Manejo de secretos
## Hallazgos
## Limitaciones y mejoras
## Video de defensa

