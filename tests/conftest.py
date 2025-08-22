"""Pytest configuration for Airflow DAG testing."""

import os
import sys
import pytest
from pathlib import Path

# Add the project root to Python path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

# Set Airflow environment variables for testing
os.environ["AIRFLOW_HOME"] = str(project_root)
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(project_root / "dags")
os.environ["AIRFLOW__CORE__PLUGINS_FOLDER"] = str(project_root / "plugins")
os.environ["AIRFLOW__CORE__EXECUTOR"] = "LocalExecutor"
os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = "sqlite:///test_airflow.db"
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"

# Configure pytest
def pytest_configure(config):
    """Configure pytest for Airflow testing."""
    config.addinivalue_line(
        "markers", "slow: marks tests as slow (deselect with '-m \"not slow\"')"
    )
    config.addinivalue_line(
        "markers", "integration: marks tests as integration tests"
    )

@pytest.fixture(scope="session", autouse=True)
def setup_test_environment():
    """Set up the test environment before running tests."""
    # Create necessary directories if they don't exist
    (project_root / "logs").mkdir(exist_ok=True)
    (project_root / "plugins").mkdir(exist_ok=True)
    
    # Initialize Airflow database for testing
    try:
        from airflow.utils.db import initdb
        initdb()
    except Exception:
        # If initdb fails, continue - this is just for testing
        pass
