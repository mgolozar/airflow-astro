FROM quay.io/astronomer/astro-runtime:13.1.0

# Copy include directory with CSV files
COPY include /opt/airflow/include
