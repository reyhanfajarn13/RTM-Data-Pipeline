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
    
    

    @task_group(group_id = 'transform_data')
    def transform_data_with_dbt():
        from airflow.operators.bash import BashOperator
        
        DBT_PROJECT_DIR = "/opt/airflow/dbt_rtm_dwh"

        @task()
        def log_dbt_start():
            """Log start of dbt transformations"""
            logging.info("=" * 60)
            logging.info("🔄 STARTING DBT TRANSFORMATIONS")
            logging.info(f"📁 dbt Project: {DBT_PROJECT_DIR}")
            logging.info("=" * 60)
            return {'status': 'started'}
        
        # dbt bronze models
        run_dbt_bronze = BashOperator(
            task_id="run_dbt_bronze",
            bash_command=f'''
            echo "============================================================"
            echo "🏃 Running dbt bronze models..."
            echo "============================================================"
            cd {DBT_PROJECT_DIR} && dbt run --select bronze
            echo ""
            echo "✅ Bronze models completed successfully"
            echo "============================================================"
            ''',
        )

        run_dbt_silver = BashOperator(
            task_id="run_dbt_silver",
            bash_command=f'''
            echo "============================================================"
            echo "🏃 Running dbt silver models..."
            echo "============================================================"
            cd {DBT_PROJECT_DIR} && dbt run --select silver
            echo ""
            echo "✅ Silver models completed successfully"
            echo "============================================================"
            ''',
        )

        run_dbt_gold = BashOperator(
            task_id="run_dbt_gold",
            bash_command=f'''
            echo "============================================================"
            echo "🏃 Running dbt gold models..."
            echo "============================================================"
            cd {DBT_PROJECT_DIR} && dbt run --select gold --target prod
            echo ""
            echo "✅ Gold models completed successfully"
            echo "============================================================"
            ''',
        )

        # dbt docs
        dbt_docs = BashOperator(
            task_id="dbt_docs_generate",
            bash_command=f'''
            echo "📚 Generating dbt documentation..."
            cd {DBT_PROJECT_DIR} && dbt docs generate
            echo "✅ Documentation generated"
            ''',
            trigger_rule='all_success',
        )
        
        start_dbt_transformations = log_dbt_start()
        
        start_dbt_transformations >> run_dbt_bronze >> run_dbt_silver >> run_dbt_gold >> dbt_docs

    @task()
    def complete_pipeline():
        """Final pipeline completion log"""
        logging.info("=" * 60)
        logging.info("🎉 PIPELINE COMPLETED SUCCESSFULLY")
        logging.info(f"⏰ Completed at: {datetime.now()}")
        logging.info("=" * 60)

    transform = transform_data_with_dbt()
    complete_data_pipeline = complete_pipeline()
    start >> extract_load_data >> transform >> complete_data_pipeline
rtm_datawarehouse_dag()

