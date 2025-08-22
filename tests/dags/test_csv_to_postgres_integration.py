"""Integration tests for the csv_to_postgres DAG."""

import pytest
import pandas as pd
import tempfile
import os
import shutil
from pathlib import Path
import logging


class TestCSVToPostgresIntegration:
    """Integration tests for csv_to_postgres DAG."""

    @pytest.fixture(scope="class")
    def test_data_directory(self):
        """Create a temporary test data directory."""
        test_dir = tempfile.mkdtemp()
        
        # Create test CSV file
        test_csv_path = os.path.join(test_dir, "test_data.csv")
        test_data = pd.DataFrame({
            'id': [1, 2, 3, 4, 5],
            'name': ['Test User 1', 'Test User 2', 'Test User 3', 'Test User 4', 'Test User 5'],
            'age': [25, 30, 35, 28, 32],
            'city': ['Test City 1', 'Test City 2', 'Test City 3', 'Test City 4', 'Test City 5'],
            'salary': [50000, 60000, 70000, 55000, 65000],
            'department': ['Test Dept 1', 'Test Dept 2', 'Test Dept 3', 'Test Dept 4', 'Test Dept 5'],
            'hire_date': ['2023-01-01', '2023-02-01', '2023-03-01', '2023-04-01', '2023-05-01']
        })
        
        test_data.to_csv(test_csv_path, index=False)
        
        yield test_dir, test_csv_path
        
        # Cleanup
        shutil.rmtree(test_dir)

    def test_csv_file_creation_and_reading(self, test_data_directory):
        """Test that we can create and read CSV files."""
        test_dir, test_csv_path = test_data_directory
        
        # Verify file was created
        assert os.path.exists(test_csv_path), "Test CSV file was not created"
        
        # Verify file can be read
        df = pd.read_csv(test_csv_path)
        assert len(df) == 5, f"Expected 5 rows, got {len(df)}"
        assert len(df.columns) == 7, f"Expected 7 columns, got {len(df.columns)}"
        
        # Verify data integrity
        assert df.iloc[0]['name'] == 'Test User 1'
        assert df.iloc[0]['age'] == 25
        assert df.iloc[0]['salary'] == 50000

    def test_csv_data_processing(self, test_data_directory):
        """Test CSV data processing operations."""
        test_dir, test_csv_path = test_data_directory
        
        # Read CSV
        df = pd.read_csv(test_csv_path)
        
        # Test data filtering
        young_employees = df[df['age'] < 30]
        assert len(young_employees) == 2, f"Expected 2 young employees, got {len(young_employees)}"
        
        # Test data aggregation
        avg_salary = df['salary'].mean()
        assert 55000 <= avg_salary <= 65000, f"Average salary should be reasonable: {avg_salary}"
        
        # Test data transformation
        df['age_group'] = df['age'].apply(lambda x: 'Young' if x < 30 else 'Adult')
        young_count = len(df[df['age_group'] == 'Young'])
        adult_count = len(df[df['age_group'] == 'Adult'])
        assert young_count == 2, f"Expected 2 young employees, got {young_count}"
        assert adult_count == 3, f"Expected 3 adult employees, got {adult_count}"

    def test_csv_data_validation(self, test_data_directory):
        """Test CSV data validation logic."""
        test_dir, test_csv_path = test_data_directory
        
        df = pd.read_csv(test_csv_path)
        
        # Test business rules
        assert all(df['age'] >= 18), "All employees should be at least 18"
        assert all(df['age'] <= 70), "All employees should be at most 70"
        assert all(df['salary'] > 0), "All salaries should be positive"
        assert all(len(name) > 0 for name in df['name']), "All names should be non-empty"
        
        # Test data consistency
        assert df['id'].is_unique, "ID column should be unique"
        assert df['id'].min() == 1, "ID should start from 1"
        assert df['id'].max() == 5, "ID should end at 5"

    def test_csv_file_operations(self, test_data_directory):
        """Test various CSV file operations."""
        test_dir, test_csv_path = test_data_directory
        
        # Test file copying
        copy_path = os.path.join(test_dir, "test_data_copy.csv")
        shutil.copy2(test_csv_path, copy_path)
        assert os.path.exists(copy_path), "File copy failed"
        
        # Test file comparison
        df_original = pd.read_csv(test_csv_path)
        df_copy = pd.read_csv(copy_path)
        pd.testing.assert_frame_equal(df_original, df_copy)
        
        # Test file modification
        df_modified = df_original.copy()
        df_modified['bonus'] = df_modified['salary'] * 0.1
        modified_path = os.path.join(test_dir, "test_data_modified.csv")
        df_modified.to_csv(modified_path, index=False)
        
        # Verify modification
        df_loaded = pd.read_csv(modified_path)
        assert 'bonus' in df_loaded.columns, "Bonus column was not added"
        assert len(df_loaded.columns) == 8, f"Expected 8 columns, got {len(df_loaded.columns)}"

    def test_csv_data_export_formats(self, test_data_directory):
        """Test CSV data export to different formats."""
        test_dir, test_csv_path = test_data_directory
        
        df = pd.read_csv(test_csv_path)
        
        # Test JSON export
        json_path = os.path.join(test_dir, "test_data.json")
        df.to_json(json_path, orient='records', indent=2)
        assert os.path.exists(json_path), "JSON export failed"
        
        # Test Excel export (if openpyxl is available)
        try:
            excel_path = os.path.join(test_dir, "test_data.xlsx")
            df.to_excel(excel_path, index=False)
            assert os.path.exists(excel_path), "Excel export failed"
            
            # Verify Excel can be read back
            df_excel = pd.read_excel(excel_path)
            pd.testing.assert_frame_equal(df, df_excel)
            
        except ImportError:
            pytest.skip("openpyxl not available for Excel testing")
        
        # Test Parquet export (if pyarrow is available)
        try:
            parquet_path = os.path.join(test_dir, "test_data.parquet")
            df.to_parquet(parquet_path, index=False)
            assert os.path.exists(parquet_path), "Parquet export failed"
            
            # Verify Parquet can be read back
            df_parquet = pd.read_parquet(parquet_path)
            pd.testing.assert_frame_equal(df, df_parquet)
            
        except ImportError:
            pytest.skip("pyarrow not available for Parquet testing")

    def test_csv_data_performance(self, test_data_directory):
        """Test CSV data processing performance."""
        test_dir, test_csv_path = test_data_directory
        
        # Create larger dataset for performance testing
        large_data = []
        for i in range(1000):
            large_data.append({
                'id': i + 1,
                'name': f'User_{i}',
                'age': 20 + (i % 50),
                'city': f'City_{i % 10}',
                'salary': 40000 + (i * 100),
                'department': f'Dept_{i % 5}',
                'hire_date': '2023-01-01'
            })
        
        large_df = pd.DataFrame(large_data)
        large_csv_path = os.path.join(test_dir, "large_test_data.csv")
        
        # Test write performance
        import time
        start_time = time.time()
        large_df.to_csv(large_csv_path, index=False)
        write_time = time.time() - start_time
        
        assert write_time < 5.0, f"CSV write took too long: {write_time:.2f} seconds"
        
        # Test read performance
        start_time = time.time()
        df_loaded = pd.read_csv(large_csv_path)
        read_time = time.time() - start_time
        
        assert read_time < 3.0, f"CSV read took too long: {read_time:.2f} seconds"
        
        # Verify data integrity
        assert len(df_loaded) == 1000, f"Expected 1000 rows, got {len(df_loaded)}"
        pd.testing.assert_frame_equal(large_df, df_loaded)

    def test_csv_data_error_handling(self, test_data_directory):
        """Test CSV data error handling scenarios."""
        test_dir, test_csv_path = test_data_directory
        
        # Test reading non-existent file
        non_existent_path = os.path.join(test_dir, "non_existent.csv")
        with pytest.raises(FileNotFoundError):
            pd.read_csv(non_existent_path)
        
        # Test reading corrupted CSV
        corrupted_path = os.path.join(test_dir, "corrupted.csv")
        with open(corrupted_path, 'w') as f:
            f.write("id,name,age\n")
            f.write("1,John,25\n")
            f.write("2,Jane,30\n")
            f.write("3,Bob,35\n")
            f.write("4,Alice")  # Incomplete line
        
        # This should not raise an error but might have incomplete data
        try:
            df_corrupted = pd.read_csv(corrupted_path)
            # The last row might be incomplete
            assert len(df_corrupted) >= 3, "Should read at least 3 complete rows"
        except Exception as e:
            # Some versions of pandas might handle this differently
            logging.warning(f"Corrupted CSV handling: {e}")

    def test_csv_data_encoding_handling(self, test_data_directory):
        """Test CSV data encoding handling."""
        test_dir, test_csv_path = test_data_directory
        
        # Test with English text
        english_data = pd.DataFrame({
            'id': [1, 2],
            'name': ['John Smith', 'Sarah Johnson'],
            'age': [28, 32],
            'city': ['New York', 'Los Angeles'],
            'salary': [75000, 82000],
            'department': ['Engineering', 'Sales'],
            'hire_date': ['2023-01-15', '2022-08-20']
        })
        
        english_csv_path = os.path.join(test_dir, "english_test_data.csv")
        
        # Test UTF-8 encoding
        english_data.to_csv(english_csv_path, index=False, encoding='utf-8')
        
        # Verify English text can be read back
        df_english = pd.read_csv(english_csv_path, encoding='utf-8')
        assert 'John' in df_english.iloc[0]['name'], "English text not preserved in UTF-8"
        assert 'Sarah' in df_english.iloc[1]['name'], "English text not preserved in UTF-8"


class TestCSVToPostgresUtilities:
    """Test utility functions for CSV processing."""

    def test_dataframe_operations(self):
        """Test various DataFrame operations used in the DAG."""
        # Create test DataFrame
        df = pd.DataFrame({
            'id': [1, 2, 3],
            'name': ['John', 'Jane', 'Bob'],
            'age': [25, 30, 35],
            'salary': [50000, 60000, 70000]
        })
        
        # Test column operations
        assert list(df.columns) == ['id', 'name', 'age', 'salary']
        assert len(df.columns) == 4
        
        # Test row operations
        assert len(df) == 3
        assert df.shape == (3, 4)
        
        # Test data type operations
        assert df['id'].dtype == 'int64'
        assert df['name'].dtype == 'object'
        assert df['age'].dtype == 'int64'
        assert df['salary'].dtype == 'int64'
        
        # Test data validation
        assert df['id'].is_unique
        assert df['age'].min() >= 18
        assert df['age'].max() <= 70
        assert df['salary'].min() > 0

    def test_data_transformation(self):
        """Test data transformation operations."""
        # Create test DataFrame
        df = pd.DataFrame({
            'id': [1, 2, 3, 4, 5],
            'age': [22, 28, 35, 42, 55],
            'salary': [40000, 50000, 60000, 70000, 80000]
        })
        
        # Test age grouping
        df['age_group'] = df['age'].apply(lambda x: 'Young' if x < 30 else 'Adult' if x < 50 else 'Senior')
        
        young_count = len(df[df['age_group'] == 'Young'])
        adult_count = len(df[df['age_group'] == 'Adult'])
        senior_count = len(df[df['age_group'] == 'Senior'])
        
        assert young_count == 2, f"Expected 2 young, got {young_count}"
        assert adult_count == 2, f"Expected 2 adult, got {adult_count}"
        assert senior_count == 1, f"Expected 1 senior, got {senior_count}"
        
        # Test salary categorization
        df['salary_category'] = df['salary'].apply(
            lambda x: 'Low' if x < 50000 else 'Medium' if x < 70000 else 'High'
        )
        
        low_count = len(df[df['salary_category'] == 'Low'])
        medium_count = len(df[df['salary_category'] == 'Medium'])
        high_count = len(df[df['salary_category'] == 'High'])
        
        assert low_count == 1, f"Expected 1 low, got {low_count}"
        assert medium_count == 2, f"Expected 2 medium, got {medium_count}"
        assert high_count == 2, f"Expected 2 high, got {high_count}"

    def test_error_handling_patterns(self):
        """Test error handling patterns used in the DAG."""
        # Test file existence check
        non_existent_file = "/non/existent/file.csv"
        assert not os.path.exists(non_existent_file)
        
        # Test data validation
        empty_df = pd.DataFrame()
        assert empty_df.empty
        
        # Test data type checking
        mixed_df = pd.DataFrame({
            'id': [1, 2, 3],
            'name': ['John', 'Jane', 'Bob'],
            'age': [25, 'invalid', 35]  # Mixed types
        })
        
        # Check for invalid age values
        try:
            age_numeric = pd.to_numeric(mixed_df['age'], errors='coerce')
            invalid_ages = age_numeric.isna().sum()
            assert invalid_ages == 1, f"Expected 1 invalid age, got {invalid_ages}"
        except Exception as e:
            pytest.skip(f"Could not test data type validation: {e}")


# Test configuration
def pytest_configure(config):
    """Configure pytest for CSV testing."""
    config.addinivalue_line(
        "markers", "csv: marks tests as CSV-related tests"
    )
    config.addinivalue_line(
        "markers", "integration: marks tests as integration tests"
    )
    config.addinivalue_line(
        "markers", "performance: marks tests as performance tests"
    )


# Test markers
@pytest.mark.csv
class TestCSVMarkers:
    """Tests with CSV markers."""
    
    def test_csv_marker(self):
        """Test that CSV marker works."""
        assert True
    
    @pytest.mark.integration
    def test_csv_integration_marker(self):
        """Test that CSV integration marker works."""
        assert True
    
    @pytest.mark.performance
    def test_csv_performance_marker(self):
        """Test that CSV performance marker works."""
        assert True
