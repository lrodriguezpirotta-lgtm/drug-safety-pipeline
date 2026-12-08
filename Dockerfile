FROM apache/airflow:3.4.0
RUN pip install --no-cache-dir pandas pyarrow requests duckdb python-dotenv
