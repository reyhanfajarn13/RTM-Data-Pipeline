from airflow.sdk import dag, task, task_group
from datetime import datetime, timedelta
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.google.cloud.transfers.postgres_to_gcs import PostgresToGCSOperator
import pandas as pd
import os

@dag(
    dag_id = "rtm_datawarehouse_dag",
    start_date = datetime(2023, 1, 1),
    schedule = "@daily",
    catchup = False,
    tags = ['data-pipeline','rtm-datawarehouse'],
    default_args = {
        "owner": "Reyhan",
        "email": ["reyhan@example.com"],
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    }
)

def rtm_datawarehouse_dag():
    @task
    def start_pipeline():
        """
        Start the pipeline.
        """
        return "Pipeline started"
    
    @task_group(group_id="extract_data")
    def read_and_extract_data_from_psql():
        @task
        def read_list_tables_in_postgres():
            try:
                hook = PostgresHook(postgres_conn_id="postgres_local")
                conn = hook.get_conn()
                cursor = conn.cursor()
                cursor.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'")
                tables = cursor.fetchall()
                cursor.close()
                conn.close()
                return tables
            except Exception as e:
                raise e

        @task
        def extract_from_postgres_to_GCS(tables: list):
            try:
                hook = PostgresHook(postgres_conn_id="postgres_local")
                conn = hook.get_conn()
                processed = []
                # tables is a list of tuples: [(table_name,), ...]
                for t in tables:
                    table_name = t[0]
                    _ = pd.read_sql(f"SELECT * FROM {table_name}", conn)
                    processed.append(table_name)
                conn.close()
                return processed
            except Exception as e:
                raise e

        tables = read_list_tables_in_postgres()
        extract_from_postgres_to_GCS(tables)
    
    @task_group(group_id="load_data")
    def load_data_from_GCS_to_BQ():
        @task
        def load_data_from_GCS_to_Bronze():
            try:
                hook = PostgresHook(postgres_conn_id="postgres_local")
                conn = hook.get_conn()
                processed = []
                # tables is a list of tuples: [(table_name,), ...]
                conn.close()
                return processed
            except Exception as e:
                raise e
        
        load_data_from_GCS_to_Bronze()

    start = start_pipeline()
    extract_data = read_and_extract_data_from_psql()
    load_data = load_data_from_GCS_to_BQ()
    
    start >> extract_data >> load_data
rtm_datawarehouse_dag()
