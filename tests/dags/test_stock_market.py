"""Tests for the stock_market DAG."""

import ast
from pathlib import Path
from datetime import datetime
import pytest


class TestStockMarketDAG:
    """Unit tests for stock_market DAG definition and structure."""

    def test_module_syntax(self):
        project_root = Path(__file__).parent.parent
        dag_file = project_root / "dags" / "stock_market.py"
        with open(dag_file, 'r', encoding='utf-8') as f:
            source = f.read()
        ast.parse(source)

    def test_dag_import(self):
        from dags.stock_market import stock_market
        assert callable(stock_market)

    def test_dag_configuration(self):
        from dags.stock_market import stock_market
        dag = getattr(stock_market, 'dag', None) or stock_market()

        assert dag.dag_id == "stock_market"
        assert dag.schedule_interval == "@daily"
        assert dag.start_date == datetime(2025, 7, 1)
        assert dag.catchup is False
        assert dag.is_paused_upon_creation is False
        assert 'stock-market' in dag.tags

    def test_task_structure(self):
        from dags.stock_market import stock_market
        dag = getattr(stock_market, 'dag', None) or stock_market()

        # Expect exactly one task: the sensor named is_api_available
        assert len(dag.tasks) == 1
        sensor_task = dag.get_task("is_api_available")
        assert sensor_task is not None
        assert sensor_task.task_id == "is_api_available"


class TestStockMarketDAGIntegration:
    """Lightweight integration checks that don't require live Airflow runtime."""

    def test_dag_file_exists(self):
        project_root = Path(__file__).parent.parent
        dag_file = project_root / "dags" / "stock_market.py"
        assert dag_file.exists(), f"DAG file not found at {dag_file}"

    def test_required_imports(self):
        try:
            from airflow.decorators import dag, task  # noqa: F401
            from airflow.sensors.base import PokeReturnValue  # noqa: F401
            assert True
        except ImportError as e:
            pytest.skip(f"Airflow not available: {e}")
