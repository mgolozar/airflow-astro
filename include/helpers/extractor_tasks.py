# include/tasks/extractor_tasks.py
from airflow.decorators import task
from airflow.operators.python import get_current_context
from include.helpers.datasets import DATASET_COCKTAIL

@task(task_id="extract_data", outlets=[DATASET_COCKTAIL])
def extract_data():
    """Fetch a random cocktail JSON, persist it, and record payload size in XCom."""
    import requests
    api = "https://www.thecocktaildb.com/api/json/v1/1/random.php"
    response = requests.get(api, timeout=15)
    response.raise_for_status()
    with open(DATASET_COCKTAIL.uri, "wb") as f:
        f.write(response.content)
    ctx = get_current_context()
    ctx["ti"].xcom_push(key="request_size", value=len(response.content))
    print("Extracting data... saved to", DATASET_COCKTAIL.uri)

@task(task_id="check_size")
def check_size():
    """Validate file exists and log the original request size from XCom."""
    import os
    path = DATASET_COCKTAIL.uri
    if not os.path.exists(path):
        raise FileNotFoundError(f"File not found: {path}")
    file_size = os.path.getsize(path)
    ctx = get_current_context()
    size = ctx["ti"].xcom_pull(task_ids="extract_data", key="request_size")
    print(f"Request size: {size} bytes; File size: {file_size} bytes")
    return file_size