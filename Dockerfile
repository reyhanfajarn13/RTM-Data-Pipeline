FROM apache/airflow:3.1.2

USER root
# Install git (needed for dbt packages)

USER airflow

# Install dbt-bigquery (which includes dbt-core)
RUN pip install --no-cache-dir dbt-bigquery