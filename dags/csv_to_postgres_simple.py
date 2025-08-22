from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
import logging
from datetime import datetime
import os

@dag(
    dag_id="csv_to_postgres_simple",
    schedule='@daily',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['etl', 'csv', 'postgres'],
    description="Simple ETL pipeline to load CSV data into PostgreSQL"
)
def csv_to_postgres_simple():
    
    def test_csv_reading():
        """Simple test to read CSV file."""
        csv_path = "/opt/airflow/include/data/sample_data.csv"
        
        if not os.path.exists(csv_path):
            logging.error(f"CSV file not found: {csv_path}")
            return f"File not found: {csv_path}"
        
        try:
            df = pd.read_csv(csv_path)
            logging.info(f"Successfully read CSV with {len(df)} rows")
            return f"Read {len(df)} rows successfully"
        except Exception as e:
            logging.error(f"Error reading CSV: {str(e)}")
            return f"Error: {str(e)}"
    
    def test_postgres_connection():
        """Test PostgreSQL connection."""
        try:
            pg_hook = PostgresHook(postgres_conn_id="postgres_default")
            result = pg_hook.get_first("SELECT 1")
            logging.info("PostgreSQL connection successful")
            return "PostgreSQL connection OK"
        except Exception as e:
            logging.error(f"PostgreSQL connection failed: {str(e)}")
            return f"Connection failed: {str(e)}"
    
    # Define tasks
    read_task = PythonOperator(
        task_id='test_csv_reading',
        python_callable=test_csv_reading
    )
    
    db_task = PythonOperator(
        task_id='test_postgres_connection',
        python_callable=test_postgres_connection
    )
    
    # Set dependencies
    read_task >> db_task
    
    return {
        'read_task': read_task,
        'db_task': db_task
    }

# Initialize DAG
dag = csv_to_postgres_simple()
