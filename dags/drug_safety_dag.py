from datetime import datetime, timedelta

from airflow.sdk import Variable, dag, task

from drug_safety_pipeline import bronze, gold, silver


@dag(
    start_date=datetime(2026, 7, 1), # a partir de que fecha se ejecutara el DAG
    schedule="@daily", #una corrida por día
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
)
def drug_safety_pipeline():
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
    def gold_task():
        gold.main()
    silver_task(bronze_task()) >> gold_task()
drug_safety_pipeline()