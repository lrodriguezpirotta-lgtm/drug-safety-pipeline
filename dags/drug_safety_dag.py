from datetime import datetime

from airflow.sdk import dag, task
from drug_safety_pipeline import bronze,silver 


@dag(
    start_date=datetime(2026, 9, 1), # a partir de que fecha se ejecutara el DAG
    schedule="@daily", #una corrida por día
    catchup=False,
)
def drug_safety_pipeline():
    @task
    def bronze_task(data_interval_start=None):
        fecha=data_interval_start.strftime("%Y%m%d")
        bronze.main(fecha)
        return fecha
    @task
    def silver_task(fecha):
        silver.main(fecha)

    silver_task(bronze_task())
drug_safety_pipeline()