from airflow.sdk import dag, task, task_group
from datetime import datetime, timedelta
from psycopg2 import connect
from airflow.providers.postgres.hooks.postgres import PostgresHook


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
    

    start = start_pipeline()

    start
rtm_datawarehouse_dag()