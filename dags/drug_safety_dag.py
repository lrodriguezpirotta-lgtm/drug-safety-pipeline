"""Archivo que define el DAG de Airflow."""
from datetime import datetime, timedelta

from airflow.sdk import Variable, dag, task

from drug_safety_pipeline import bronze, lookback, silver


@dag(
    start_date=datetime(2026, 4, 1), #a partir de que fecha existe el DAG.
    schedule="@daily", #una corrida por día
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
)
def drug_safety_pipeline():
    """Define el DAG y sus cuatro tareas: bronze, silver, lookback y dbt, en ese orden.

    Corre una vez por día y procesa la fecha que le asigna Airflow. Las tres primeras
    llaman a la función main de su módulo; la última corre dbt build, que arma las
    vistas de gold, corre los tests y el snapshot.
    """
    @task
    def bronze_task(data_interval_start=None):
        fecha=data_interval_start.strftime("%Y%m%d")
        max_dias_sin_datos = int(Variable.get("max_dias_sin_datos", default=150))
        bronze.main(fecha, max_dias_sin_datos)
        return fecha
    @task
    def silver_task(fecha):
        silver.main(fecha)
    @task
    def lookback_task():
        lookback.main()
    @task.bash(cwd="/opt/airflow")
    def dbt_task():
        return "/home/airflow/dbt_venv/bin/dbt build --project-dir dbt --profiles-dir dbt"

    silver_task(bronze_task())>>lookback_task()>>dbt_task()
drug_safety_pipeline()