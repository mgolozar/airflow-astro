-- Create table for CSV data
-- This table will be created automatically by the DAG, but you can also run it manually

CREATE TABLE IF NOT EXISTS csv_data (
    id SERIAL PRIMARY KEY,
     
    "name" TEXT,
    "age" INTEGER,
    "city" TEXT,
    "salary" INTEGER,
    "department" TEXT,
    "hire_date" DATE,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create index for better performance
CREATE INDEX IF NOT EXISTS idx_csv_data_name ON csv_data("name");
CREATE INDEX IF NOT EXISTS idx_csv_data_department ON csv_data("department");
CREATE INDEX IF NOT EXISTS idx_csv_data_hire_date ON csv_data("hire_date");

-- Grant permissions (adjust as needed)
-- GRANT SELECT, INSERT, UPDATE, DELETE ON csv_data TO your_user;
-- GRANT USAGE, SELECT ON SEQUENCE csv_data_id_seq TO your_user;
