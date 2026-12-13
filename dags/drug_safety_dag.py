"""Archivo que define el DAG de Airflow."""
from datetime import datetime, timedelta

from airflow.sdk import Variable, dag, task

from drug_safety_pipeline import bronze, gold, silver, lookback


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
    """Función que define el DAG de Airflow y sus tareas.
    
    El DAG se ejecuta una vez al día, y en orden bronze-silver-gold. Cada tarea llama a la función main de su respectivo módulo, que hace todo el trabajo de extracción, transformación y carga de datos. 
    Se puede ejecutar manualmente desde la interfaz de Airflow, o dejar que se ejecute automáticamente según el schedule definido.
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
    def gold_task():
        gold.main()
    @task
    def lookback_task():
        lookback.main()
    silver_task(bronze_task())>>lookback_task()>>gold_task()
drug_safety_pipeline()