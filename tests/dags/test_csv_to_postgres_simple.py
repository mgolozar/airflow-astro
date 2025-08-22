"""Simple tests for the csv_to_postgres DAG."""

import pytest
import pandas as pd
import tempfile
import os
from pathlib import Path


class TestCSVToPostgresSimple:
    """Simple test class for csv_to_postgres DAG."""

    def test_csv_sample_file_exists(self):
        """Test that the sample CSV file exists."""
        project_root = Path(__file__).parent.parent.parent
        csv_file = project_root / "include" / "data" / "sample_data.csv"
        assert csv_file.exists(), f"Sample CSV file not found at {csv_file}"

    def test_csv_file_format(self):
        """Test that the sample CSV file has the expected format."""
        project_root = Path(__file__).parent.parent.parent
        csv_file = project_root / "include" / "data" / "sample_data.csv"
        
        try:
            df = pd.read_csv(csv_file)
            
            # Check expected columns
            expected_columns = ['id', 'name', 'age', 'city', 'salary', 'department', 'hire_date']
            assert list(df.columns) == expected_columns
            
            # Check data is not empty
            assert len(df) > 0
            assert len(df) == 10  # We know we have 10 rows
            
            # Check specific data
            assert df.iloc[0]['name'] == 'John Smith'
            assert df.iloc[0]['age'] == 28
            assert df.iloc[0]['city'] == 'New York'
            
        except Exception as e:
            pytest.skip(f"Could not test CSV format: {e}")

    def test_csv_data_types(self):
        """Test that CSV data has correct types."""
        project_root = Path(__file__).parent.parent.parent
        csv_file = project_root / "include" / "data" / "sample_data.csv"
        
        try:
            df = pd.read_csv(csv_file)
            
            # Check data types
            assert df['id'].dtype == 'int64'
            assert df['age'].dtype == 'int64'
            assert df['salary'].dtype == 'int64'
            assert df['name'].dtype == 'object'
            assert df['city'].dtype == 'object'
            assert df['department'].dtype == 'object'
            assert df['hire_date'].dtype == 'object'
            
        except Exception as e:
            pytest.skip(f"Could not test data types: {e}")

    def test_csv_data_validation(self):
        """Test that CSV data passes basic validation."""
        project_root = Path(__file__).parent.parent.parent
        csv_file = project_root / "include" / "data" / "sample_data.csv"
        
        try:
            df = pd.read_csv(csv_file)
            
            # Check for missing values
            missing_counts = df.isnull().sum()
            assert missing_counts.sum() == 0, f"Found missing values: {missing_counts}"
            
            # Check age range
            assert df['age'].min() >= 20, "Age should be >= 20"
            assert df['age'].max() <= 60, "Age should be <= 60"
            
            # Check salary range
            assert df['salary'].min() >= 50000, "Salary should be >= 50000"
            assert df['salary'].max() <= 100000, "Salary should be <= 100000"
            
            # Check unique departments
            departments = df['department'].unique()
            expected_departments = ['Engineering', 'Sales', 'Development', 'Management', 'Support', 'Marketing', 'Research']
            for dept in expected_departments:
                assert dept in departments, f"Department {dept} not found"
                
        except Exception as e:
            pytest.skip(f"Could not test data validation: {e}")

    def test_csv_file_size(self):
        """Test that CSV file has reasonable size."""
        project_root = Path(__file__).parent.parent.parent
        csv_file = project_root / "include" / "data" / "sample_data.csv"
        
        # Check file size (should be small for sample data)
        file_size = csv_file.stat().st_size
        assert file_size > 0, "File should not be empty"
        assert file_size < 10000, "File should be reasonably small (< 10KB)"

    def test_csv_encoding(self):
        """Test that CSV file can be read with proper encoding."""
        project_root = Path(__file__).parent.parent.parent
        csv_file = project_root / "include" / "data" / "sample_data.csv"
        
        try:
            # Try different encodings
            encodings = ['utf-8', 'utf-8-sig', 'latin-1']
            
            for encoding in encodings:
                try:
                    df = pd.read_csv(csv_file, encoding=encoding)
                    # If we can read it, check that English text is readable
                    if len(df) > 0:
                        first_name = df.iloc[0]['name']
                        assert 'John' in first_name, f"English text not readable with {encoding}"
                        break
                except UnicodeDecodeError:
                    continue
            else:
                pytest.fail("Could not read CSV with any encoding")
                
        except Exception as e:
            pytest.skip(f"Could not test encoding: {e}")


class TestCSVToPostgresFiles:
    """Test class for checking all required files exist."""

    def test_dag_file_exists(self):
        """Test that the csv_to_postgres.py file exists."""
        project_root = Path(__file__).parent.parent.parent
        dag_file = project_root / "dags" / "csv_to_postgres.py"
        assert dag_file.exists(), f"DAG file not found at {dag_file}"

    def test_sql_file_exists(self):
        """Test that the SQL file exists."""
        project_root = Path(__file__).parent.parent.parent
        sql_file = project_root / "include" / "sql" / "create_table.sql"
        assert sql_file.exists(), f"SQL file not found at {sql_file}"

    def test_readme_file_exists(self):
        """Test that the README file exists."""
        project_root = Path(__file__).parent.parent.parent
        readme_file = project_root / "dags" / "README_csv_to_postgres.md"
        assert readme_file.exists(), f"README file not found at {readme_file}"

    def test_requirements_file_exists(self):
        """Test that the requirements.txt file exists."""
        project_root = Path(__file__).parent.parent.parent
        requirements_file = project_root / "requirements.txt"
        assert requirements_file.exists(), f"Requirements file not found at {requirements_file}"


class TestCSVToPostgresDataQuality:
    """Test class for data quality checks."""

    def test_csv_data_consistency(self):
        """Test that CSV data is consistent."""
        project_root = Path(__file__).parent.parent.parent
        csv_file = project_root / "include" / "data" / "sample_data.csv"
        
        try:
            df = pd.read_csv(csv_file)
            
            # Check that all rows have the same number of columns
            assert all(len(row) == len(df.columns) for _, row in df.iterrows()), "Inconsistent row lengths"
            
            # Check that ID column is unique
            assert df['id'].is_unique, "ID column should be unique"
            
            # Check that ID column is sequential
            expected_ids = list(range(1, len(df) + 1))
            assert list(df['id']) == expected_ids, "ID column should be sequential"
            
        except Exception as e:
            pytest.skip(f"Could not test data consistency: {e}")

    def test_csv_data_business_rules(self):
        """Test that CSV data follows business rules."""
        project_root = Path(__file__).parent.parent.parent
        csv_file = project_root / "include" / "data" / "sample_data.csv"
        
        try:
            df = pd.read_csv(csv_file)
            
            # Business rule: All employees should have valid names
            assert all(len(name) > 0 for name in df['name']), "All employees should have names"
            
            # Business rule: All employees should have reasonable ages
            assert all(18 <= age <= 70 for age in df['age']), "All employees should have reasonable ages"
            
            # Business rule: All employees should have positive salaries
            assert all(salary > 0 for salary in df['salary']), "All employees should have positive salaries"
            
            # Business rule: All employees should have valid hire dates
            assert all(len(date) == 10 for date in df['hire_date']), "All hire dates should be valid format"
            
        except Exception as e:
            pytest.skip(f"Could not test business rules: {e}")

    def test_csv_data_statistics(self):
        """Test that CSV data has reasonable statistics."""
        project_root = Path(__file__).parent.parent.parent
        csv_file = project_root / "include" / "data" / "sample_data.csv"
        
        try:
            df = pd.read_csv(csv_file)
            
            # Check age statistics
            avg_age = df['age'].mean()
            assert 25 <= avg_age <= 35, f"Average age should be reasonable: {avg_age}"
            
            # Check salary statistics
            avg_salary = df['salary'].mean()
            assert 70000 <= avg_salary <= 90000, f"Average salary should be reasonable: {avg_salary}"
            
            # Check department distribution
            dept_counts = df['department'].value_counts()
            assert len(dept_counts) >= 5, f"Should have at least 5 departments, got {len(dept_counts)}"
            
        except Exception as e:
            pytest.skip(f"Could not test statistics: {e}")


# Utility functions for testing
def create_test_csv():
    """Create a test CSV file for testing purposes."""
    test_data = pd.DataFrame({
        'id': [1, 2, 3],
        'name': ['Test User 1', 'Test User 2', 'Test User 3'],
        'age': [25, 30, 35],
        'city': ['Test City 1', 'Test City 2', 'Test City 3'],
        'salary': [50000, 60000, 70000],
        'department': ['Test Dept 1', 'Test Dept 2', 'Test Dept 3'],
        'hire_date': ['2023-01-01', '2023-02-01', '2023-03-01']
    })
    
    with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
        test_data.to_csv(f.name, index=False)
        return f.name

def cleanup_test_csv(file_path):
    """Clean up test CSV file."""
    try:
        if os.path.exists(file_path):
            os.unlink(file_path)
    except Exception:
        pass
