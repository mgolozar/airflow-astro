from airflow.decorators import dag, task
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from pendulum import datetime
from datetime import timedelta
from airflow.datasets import Dataset
from include.helpers.datasets import DATASET_COCKTAIL
 

@dag(
    dag_id="ecom",
    start_date=datetime(2025, 1, 1),
    schedule=[DATASET_COCKTAIL],
    catchup=True,
    description="Ecommerce DAG",
    tags=["ecommerce"],
    default_args={
      
        "retries": 1 
    },
    dagrun_timeout=timedelta(minutes=20),
    max_consecutive_failed_dag_runs=2
)
def ecom():
    @task(task_id="extract_data")
    def extract_data():
        pass


ecom()        
