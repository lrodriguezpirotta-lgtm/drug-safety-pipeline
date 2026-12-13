FROM apache/airflow:3.4.0
RUN pip install --no-cache-dir pandas pyarrow requests "duckdb==2.0.1" python-dotenv

RUN python -m venv /home/airflow/dbt_venv && \
    /home/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-core<2" "dbt-duckdb==1.11.1" "duckdb==2.0.1"