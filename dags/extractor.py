# dags/extractor.py
from airflow.decorators import dag
from pendulum import datetime
from include.helpers.extractor_tasks import extract_data, check_size
from include.stock_market.tasks import _handle_failed_dag_run
@dag(
    dag_id="extractor",
    start_date=datetime(2025, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    on_failure_callback=_handle_failed_dag_run
)
def extractor():
    extract_data() >> check_size()

dag = extractor()