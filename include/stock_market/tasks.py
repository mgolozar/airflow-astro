from airflow.hooks.base import BaseHook
import json
from minio import Minio
from io import BytesIO
from airflow.exceptions import AirflowNotFoundException
from typing import Optional

BUCKET_NAME = 'stock-market'


def _create_minio_client() -> Minio:
    minio_conn = BaseHook.get_connection('minio')
    return Minio(
        endpoint=minio_conn.extra_dejson['endpoint_url'].split('//')[1],
        access_key=minio_conn.login,
        secret_key=minio_conn.password,
        secure=False
    )

def _get_stock_prices(url, symbol):
    import requests
    
    url = f"{url}{symbol}?metrics=high?&interval=1d&range=1y"
    api = BaseHook.get_connection('stock_api')
    response = requests.get(request_url, headers=api.extra_dejson.get('headers', {}))
    response.raise_for_status()
    return json.dumps(response.json()['chart']['result'][0])

def _store_prices(stock):
    client = _create_minio_client()
    
    if not client.bucket_exists(BUCKET_NAME):
        client.make_bucket(BUCKET_NAME)
    stock = json.loads(stock)
    symbol = stock['meta']['symbol']
    data = json.dumps(stock, ensure_ascii=False).encode('utf8')
    objw = client.put_object(
        bucket_name=BUCKET_NAME,
        object_name=f'{symbol}/prices.json',
        data=BytesIO(data),
        length=len(data)
    )
    return f'{objw.bucket_name}/{symbol}'
    

def _get_formatted_csv(path):
    client = _create_minio_client()
    prefix_name=f"{path.split('/')[1]}/formatted_prices/"
    objects=client.list_objects(BUCKET_NAME,prefix=prefix_name,recursive=True)
    for obj in objects:
        if obj.object_name.endswith('.csv'):
            return obj.object_name.strip()

    return AirflowNotFoundException('The csv file does not exist')        



def _handle_failed_dag_run(context):
    print(f"Dag run {context['dag_run'].dag_id} failed")
    print(f"Error: {context['exception']}")
    print(f"Traceback: {context['exception_traceback']}")
    print(f"Dag run id: {context['dag_run'].run_id}")
    print(f"Dag run start: {context['dag_run'].start_date}")
    print(f"Dag run end: {context['dag_run'].end_date}")
    print(f"Dag run state: {context['dag_run'].state}")
    print(f"Dag run conf: {context['dag_run'].conf}")
    print(f"Dag run data_interval_start: {context['dag_run'].data_interval_start}")
    print(f"Dag run data_interval_end: {context['dag_run'].data_interval_end}")
    print(f"Dag run data_interval_start: {context['dag_run'].data_interval_start}")
    print(f"Dag run data_interval_end: {context['dag_run'].data_interval_end}")
