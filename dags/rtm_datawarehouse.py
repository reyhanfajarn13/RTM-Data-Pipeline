from airflow.sdk import dag, task, task_group
from datetime import datetime, timedelta
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from google.cloud import bigquery
import pandas as pd
import logging
import json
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

        logging.info("""Start the pipeline.""")
        return "Pipeline started"
    
    @task_group(group_id="extract_data")
    def extract_load_data_from_psql():
        @task
        def read_list_tables_in_postgres():
            try:
                hook = PostgresHook(postgres_conn_id="postgres_local")
                conn = hook.get_conn()
                logging.info("Connection to Postgres established successfully.")
                cursor = conn.cursor()
                cursor.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'")
                tables = cursor.fetchall()
                tables = json.dumps([items[0] for items in tables])
                logging.info(f"Tables retrieved: {tables}")
                cursor.close()
                conn.close()
                return tables
            except Exception as e:
                logging.error(f"Error in read_list_tables_in_postgres: {e}")
                raise e

        @task
        def load_data_from_psql_to_BigQuery(tables):
            try:
                pg_hook = PostgresHook(postgres_conn_id="postgres_local")
                pg_conn = pg_hook.get_conn()
                bq_hook = BigQueryHook(
                    gcp_conn_id="gcp_connection",
                    use_legacy_sql=False
                )
                client = bq_hook.get_client(project_id="data-engineering-project123")

                # Parse tables if it's a JSON string
                if isinstance(tables, str):
                    tables = json.loads(tables)
                
                for table in tables:
                    logging.info(f"Processing table: {table}")
                    df = pd.read_sql(f"SELECT * FROM {table}", pg_conn)
                    
                    # Define destination table in BigQuery
                    # Adjust project_id and dataset_id as needed
                    dataset_id = "rtm_dwh_staging"
                    table_id = f"{dataset_id}.{f'stg_{table}'}"
                    
                    logging.info(f"Loading dataframe to {table_id}")
                    job = client.load_table_from_dataframe(
                        dataframe=df,
                        destination=table_id,
                        job_config=bigquery.LoadJobConfig(
                            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                        )
                    )
                    logging.info(f"Job ID: {job.job_id}")
                    job.result(timeout=600)  # Wait for job to complete
                
                pg_conn.close()
                if job.state == 'DONE':
                    logging.info(f"Table {table_id} loaded successfully.")
                else:
                    logging.error(f"Table {table_id} loading failed with state: {job.state}")
                return logging.info("All tables processed successfully.")
            except Exception as e:
                logging.error(f"Error in load_data_from_psql_to_BigQuery: {e}")
                raise e

        tables = read_list_tables_in_postgres()
        load_data_from_psql_to_BigQuery(tables)
    
    
    start = start_pipeline()
    extract_load_data = extract_load_data_from_psql()
    
    start >> extract_load_data 

    @task_group(group_id = 'transform_data')
    def transform_data_with_dbt():
        @task
        def run_dbt_models():
            try:
                dbt_cmd = "dbt run --profiles-dir . --project-dir /usr/local/airflow/dags/rtm_datawarehouse/dbt/rtm_dwh"
                logging.info(f"Running dbt command: {dbt_cmd}")
                os.system(dbt_cmd)
                logging.info("✅ dbt models ran successfully")
                return "dbt models ran successfully"
            except Exception as e:
                logging.error(f"Error in run_dbt_models: {e}")
                raise e

        run_dbt_models()

rtm_datawarehouse_dag()


