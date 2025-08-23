from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable
from include.stock_market.tasks import _handle_failed_dag_run
import pandas as pd
import logging
from datetime import datetime
import os

# Get configuration from Airflow Variables (set these in Airflow UI)
CSV_FILE_PATH = Variable.get("csv_file_path", "/opt/airflow/include/data/sample_data.csv")
TABLE_NAME = Variable.get("table_name", "csv_data")
POSTGRES_CONN_ID = Variable.get("postgres_conn_id", "postgres_default")

@dag(
    dag_id="csv_to_postgres",
    schedule='@daily',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['etl', 'csv', 'postgres', 'data-loading'],
    description="ETL pipeline to load CSV data into PostgreSQL database",
    on_failure_callback=_handle_failed_dag_run
)
def csv_to_postgres_etl():
    """
    ETL Pipeline: Read CSV file and load into PostgreSQL database.
    
    This DAG performs the following steps:
    1. Validate CSV file exists and is readable
    2. Read and validate CSV data
    3. Create target table if not exists
    4. Load data into PostgreSQL
    5. Verify data loading success
    """
    
    def validate_csv_file(**context):
        """Validate that the CSV file exists and is readable."""
        try:
            if not os.path.exists(CSV_FILE_PATH):
                raise FileNotFoundError(f"CSV file not found: {CSV_FILE_PATH}")
            
            # Try to read first few lines to validate format
            df_sample = pd.read_csv(CSV_FILE_PATH, nrows=5)
            logging.info(f"CSV file validated successfully. Shape: {df_sample.shape}")
            logging.info(f"Columns: {list(df_sample.columns)}")
            
            # Store file info in XCom for next tasks
            context['task_instance'].xcom_push(key='csv_columns', value=list(df_sample.columns))
            context['task_instance'].xcom_push(key='csv_shape', value=df_sample.shape)
            
            return "CSV file validation successful"
            
        except Exception as e:
            logging.error(f"CSV validation failed: {str(e)}")
            raise
    
    def read_csv_data(**context):
        """Read CSV data and perform basic validation."""
        try:
            # Read CSV file
            df = pd.read_csv(CSV_FILE_PATH)
            
            # Basic data validation
            if df.empty:
                raise ValueError("CSV file is empty")
            
            # Check for missing values
            missing_counts = df.isnull().sum()
            logging.info(f"Missing values per column: {missing_counts.to_dict()}")
            
            # Data type information
            #dtypes = df.dtypes.to_dict()
            dtypes=df.dtypes.astype(str).to_dict()
            logging.info(f"Data types: {dtypes}")
            
            # Store data info in XCom
            context['task_instance'].xcom_push(key='total_rows', value=len(df))
            context['task_instance'].xcom_push(key='data_types', value=dtypes)
            
            # Convert DataFrame to list of dictionaries for database insertion
            records = df.to_dict('records')
            context['task_instance'].xcom_push(key='data_records', value=records)
            
            logging.info(f"Successfully read {len(df)} rows from CSV")
            return f"Read {len(df)} rows successfully"
            
        except Exception as e:
            logging.error(f"Error reading CSV: {str(e)}")
            raise
    
    def create_table_if_not_exists(**context):
        """Create the target table if it doesn't exist."""
        try:
            # Get columns from previous task
            columns = context['task_instance'].xcom_pull(task_ids='validate_csv_file', key='csv_columns')
            dtypes = context['task_instance'].xcom_pull(task_ids='read_csv_data', key='data_types')
            
            # Map pandas dtypes to PostgreSQL types
            pg_type_mapping = {
                'object': 'TEXT',
                'int64': 'INTEGER',
                'float64': 'DOUBLE PRECISION',
                'bool': 'BOOLEAN',
                'datetime64[ns]': 'TIMESTAMP'
            }
            
            # Build CREATE TABLE SQL ensuring no duplicate primary key column name
            # Determine a primary key column name that does not collide with CSV columns
            existing_columns_lower = {c.lower() for c in columns}
            preferred_pk_name = 'id'
            if preferred_pk_name in existing_columns_lower:
                # Find a non-colliding surrogate key name
                base_name = 'row_id'
                candidate_name = base_name
                suffix = 1
                while candidate_name.lower() in existing_columns_lower:
                    candidate_name = f"{base_name}_{suffix}"
                    suffix += 1
                primary_key_column_name = candidate_name
            else:
                primary_key_column_name = preferred_pk_name

            column_definitions = []
            for col in columns:
                pg_type = pg_type_mapping.get(str(dtypes.get(col, 'object')), 'TEXT')
                column_definitions.append(f'"{col}" {pg_type}')

            create_table_sql = f"""
            CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
                {primary_key_column_name} SERIAL PRIMARY KEY,
                {', '.join(column_definitions)},
                loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
            
            # Execute SQL using PostgresHook
            pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
            pg_hook.run(create_table_sql)
            
            logging.info(f"Table {TABLE_NAME} created/verified successfully")
            return "Table creation successful"
            
        except Exception as e:
            logging.error(f"Table creation failed: {str(e)}")
            raise
    
    def load_data_to_postgres(**context):
        """Load CSV data into PostgreSQL table."""
        try:
            # Get data from previous task
            records = context['task_instance'].xcom_pull(task_ids='read_csv_data', key='data_records')
            columns = context['task_instance'].xcom_pull(task_ids='validate_csv_file', key='csv_columns')
            
            if not records:
                raise ValueError("No data records found")
            
            # Prepare INSERT statement
            columns_str = ', '.join([f'"{col}"' for col in columns])
            placeholders = ', '.join(['%s'] * len(columns))
            
            insert_sql = f"""
            INSERT INTO {TABLE_NAME} ({columns_str})
            VALUES ({placeholders})
            """
            
            # Execute bulk insert
            pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
            
            # Convert records to list of tuples
            data_values = [[record.get(col, None) for col in columns] for record in records]
            
            # Execute bulk insert
            pg_hook.run(insert_sql, parameters=data_values)
            
            logging.info(f"Successfully loaded {len(records)} rows into {TABLE_NAME}")
            return f"Loaded {len(records)} rows successfully"
            
        except Exception as e:
            logging.error(f"Data loading failed: {str(e)}")
            raise
    
    def verify_data_loading(**context):
        """Verify that data was loaded correctly."""
        try:
            # Get expected row count
            expected_rows = context['task_instance'].xcom_pull(task_ids='read_csv_data', key='total_rows')
            
            # Query actual row count
            pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
            result = pg_hook.get_first(f"SELECT COUNT(*) FROM {TABLE_NAME}")
            actual_rows = result[0] if result else 0
            
            logging.info(f"Expected rows: {expected_rows}, Actual rows: {actual_rows}")
            
            if actual_rows >= expected_rows:
                logging.info("Data loading verification successful!")
                return f"Verification successful: {actual_rows} rows in database"
            else:
                raise ValueError(f"Data loading verification failed. Expected: {expected_rows}, Got: {actual_rows}")
                
        except Exception as e:
            logging.error(f"Verification failed: {str(e)}")
            raise
    
    # Define task dependencies
    validate_task = PythonOperator(
        task_id='validate_csv_file',
        python_callable=validate_csv_file
    )
    
    read_task = PythonOperator(
        task_id='read_csv_data',
        python_callable=read_csv_data
    )
    
    create_table_task = PythonOperator(
        task_id='create_table_if_not_exists',
        python_callable=create_table_if_not_exists
    )
    
    load_task = PythonOperator(
        task_id='load_data_to_postgres',
        python_callable=load_data_to_postgres
    )
    
    verify_task = PythonOperator(
        task_id='verify_data_loading',
        python_callable=verify_data_loading
    )
    
    # Set task dependencies
    validate_task >> read_task >> create_table_task >> load_task >> verify_task
    
    return {
        'validate_task': validate_task,
        'read_task': read_task,
        'create_table_task': create_table_task,
        'load_task': load_task,
        'verify_task': verify_task
    }

# Initialize the DAG
dag = csv_to_postgres_etl()
