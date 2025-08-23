"""
Stock market DAG
-----------------
Daily sensor-based DAG that checks the availability of a stock market API
before downstream processing (future tasks). The sensor builds a request URL
from an Airflow connection named `stock_api` and polls until a condition is met.

Airflow connection requirements (Admin > Connections > `stock_api`):
- Host: Base URL of the API (e.g., https://query1.finance.yahoo.com)
- Extra (JSON):
  {
    "endpoint": "/v7/finance/quote?symbols=AAPL",
    "headers": { "Accept": "application/json" }
  }

No changes to runtime behavior are made; only comments/docstrings are added.
"""

from airflow.decorators import dag ,task 
from airflow.hooks.base import BaseHook
from airflow.sensors.base import PokeReturnValue
from airflow.operators.python import PythonOperator
from datetime import datetime
import pendulum
from include.stock_market.tasks import _get_stock_prices, _store_prices, _get_formatted_csv,BUCKET_NAME
from airflow.providers.docker.operators.docker import DockerOperator

from astro import sql as aql
from astro.files import File
from astro.sql.table import Table,Metadata

SYMBOL='NVDA'

@dag(
    dag_id="stock_market",
    start_date=pendulum.datetime(2025, 7, 1, tz="UTC"),
    schedule='@daily',
    catchup=False,
    tags=['stock-market'],
    description="Stock market data processing DAG"
)
def stock_market():
    """
    Stock market data processing workflow.
    
    This DAG is designed for daily stock market data operations.
    Currently contains a placeholder task for future implementation.
    """
    # Sensor task: periodically poll an external API and finish when a
    # condition is satisfied. The decorator arguments control polling cadence
    # (poke_interval), max wait (timeout), and execution mode.
    @task.sensor(poke_interval=30, timeout=300, mode='poke')
    def is_api_available() -> PokeReturnValue:
        """
        Poll the configured stock API until the readiness condition is met.

        Reads the `stock_api` connection to assemble the request URL and
        headers, performs a GET request, and returns a PokeReturnValue with:
        - is_done: boolean indicating the sensor can complete
        - xcom_value: the requested URL for downstream visibility
        """
        import requests
        # Fetch API connection details from Airflow (host and extras)
        api = BaseHook.get_connection(conn_id='stock_api')
        # Build full URL from host and extra.endpoint
        url=f"{api.host}{api.extra_dejson['endpoint']}"
        print(url)
        # Perform the HTTP GET with optional headers from connection extras
        response = requests.get(url, headers=api.extra_dejson['headers'])
        # Ready when API responds OK
        condition = response.status_code == 200
        # Return standard sensor outcome and provide URL via XCom
        return PokeReturnValue(is_done=condition, xcom_value=url)
    
    get_stock_prices=PythonOperator(
        task_id='get_stock_prices',
        python_callable=_get_stock_prices,
        op_kwargs={'url':'{{ ti.xcom_pull(task_ids="is_api_available") }}','symbol':SYMBOL}
    )

    store_prices = PythonOperator(
        task_id='store_prices',
        python_callable=_store_prices,
        op_kwargs={'stock':'{{ ti.xcom_pull(task_ids="get_stock_prices") }}'}
    )


    format_prices = DockerOperator(
        task_id='format_prices',
        image='airflow/stock-app',
        container_name='format_prices',
        api_version='auto',
        auto_remove='success',
        docker_url='tcp://docker-proxy:2375',
        network_mode='container:spark-master',
        tty=True,
        xcom_all=False,
        mount_tmp_dir=False,
        environment={
            'SPARK_APPLICATION_ARGS': '{{ ti.xcom_pull(task_ids="store_prices") }}',
            'TZ': 'UTC'
        }
    )

    get_formatted_csv=PythonOperator(
        task_id='get_formatted_csv',
        python_callable=_get_formatted_csv,
        op_kwargs={'path':'{{ ti.xcom_pull(task_ids="store_prices") }}'}
    )


    load_to_dw=aql.load_file(
        task_id='load_to_dw',
        input_file=File(
            path=f"s3://{BUCKET_NAME}/{{{{ ti.xcom_pull(task_ids='get_formatted_csv') | trim }}}}",
            conn_id='minio'
        ),
        output_table=Table(name='stock_market',conn_id='postgres',  metadata=Metadata(schema='public')),
        load_options={
            
            'aws_access_key_id':BaseHook.get_connection('minio').login,
            'aws_secret_access_key':BaseHook.get_connection('minio').password,
            'endpoint_url':BaseHook.get_connection('minio').extra_dejson.get('endpoint_url', BaseHook.get_connection('minio').host)
        }
       
    )
    # Verify data loaded into DW
    def _verify_dw_load():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id='postgres')
        result = hook.get_first("SELECT COUNT(*) FROM public.stock_market")
        row_count = int(result[0]) if result else 0
        if row_count <= 0:
            raise ValueError("No rows found in public.stock_market after load")
        print(f"Loaded rows in public.stock_market: {row_count}")
        return row_count

    verify_dw_load = PythonOperator(
        task_id='verify_dw_load',
        python_callable=_verify_dw_load
    )

    # Orchestrate tasks
    is_api_available() >> get_stock_prices >> store_prices  >> format_prices >> get_formatted_csv >> load_to_dw >> verify_dw_load

# Initialize the DAG
stock_market()