from datetime import datetime
from airflow import DAG
from airflow.decorators import task

with DAG(
    dag_id="hello_dag",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    @task
    def say_hello():
        print("Hello weather-ETL")

    say_hello()