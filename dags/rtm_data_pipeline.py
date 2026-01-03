from datetime import datetime, timedelta
from airflow.sdk import dag,task, task_group
from airflow.utils.email import send_email_smtp
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.bash import BashOperator
import pandas as pd
import psycopg2 as psql
import logging
#from extract_to_postgres import process_csv_data_to_postgres


@dag(
    dag_id='rtm_data_pipeline',
    schedule="@daily",
    start_date=datetime(2025, 11, 1),
    catchup=False,
    tags=['data-pipeline','rtm-data-pipeline'],
        default_args={
        "owner": "reyhan",
        #"retries": 2,
        #"retry_delay": timedelta(minutes=3),
    },
)
def rtm_data_pipeline():
    @task()
    def pipeline_start_to_send_email():
        # logika cek data
        try:
            subject = "[Airflow] RTM Data Pipeline Started 🚀"
            body = """
            Hi Team,<br><br>
            The pipeline of RTM Data Pipeline
            <b>notify_pipeline_start_dag</b> has just started.<br>
            Time: {time}<br><br>
            Regards,<br>
            Airflow Bot 🤖
            """.format(time=datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

            send_email_smtp(
                to=["reyhanfajarn13@gmail.com"],  # bisa multiple
                subject=subject,
                html_content=body,
                conn_id="gmail_smtp",  # connection ID yang kamu buat di UI
            )
        except Exception as e:
            print(f"❌ Error sending email: {e}")
            raise e
        
    @task_group(group_id="etl_data_to_postgres")
    def insert_data_to_postgres():

        @task()
        def extract_distributor_orders_data():
            try:
                df = pd.read_csv("/opt/airflow/raw_data/distributor_orders_full_1000.csv")
                return df
            except Exception as e:
                print(f"❌ Error extracting raw data: {e}")
                raise e
        @task()
        def extract_route_sales_target():
            try:
                df2 = pd.read_csv("/opt/airflow/raw_data/route_sales_target.csv")
                return df2
            except Exception as e:
                print(f"❌ Error extracting route sales target: {e}")
                raise e

        @task()
        def extract_mt_sales_data():
            try:
                df3 = pd.read_csv("/opt/airflow/raw_data/coca_cola_mt_sales.csv", delimiter=";")
                logging.info(df3.head(10))
                return df3
            except Exception as e:
                logging.error(f"❌ Error extracting mt sales data: {e}")
                raise e

        @task()    
        def create_table_gt_distributor_orders_data(df: pd.DataFrame,df2: pd.DataFrame):
            try:
                df.columns = [col.lower().replace(" ","_") for col in df.columns]
                df2.columns = [col.lower().replace(" ","_") for col in df2.columns]
                df = pd.merge(df,df2,on="route_id",how="inner")
                create_table_query = f"""
                    CREATE TABLE if not exists distributor_orders (
                    distributor_code VARCHAR(50),
                    distributor_name VARCHAR(255),
                    order_number VARCHAR(50) PRIMARY KEY,
                    order_date VARCHAR(255),
                    order_cancel_reason VARCHAR(255),
                    outlet_code VARCHAR(50),
                    outlet_name VARCHAR(255),
                    credit_limit BIGINT,
                    outlet_due_days BIGINT,
                    article_code VARCHAR(50),
                    article_name VARCHAR(255),
                    total_quantity BIGINT,
                    uc_quantity BIGINT,
                    route_id VARCHAR(50),
                    seller_name VARCHAR(255),
                    sales_target BIGINT
                );
                """
                hook = PostgresHook(postgres_conn_id="postgres_local")
                hook.run(create_table_query)
                return df
            except Exception as e:
                print(f"❌ Error transforming data: {e}")
                raise e
        @task()
        def create_table_mt_sales_data(df3: pd.DataFrame):
            try:
                df3.columns = (df3.columns
                               .str.strip()
                               .str.replace(r'\s+', '_', regex=True)
                               )

                create_table_query = f"""
                    CREATE TABLE if not exists mt_sales (
                    retailer VARCHAR(100),
                    retailer_id VARCHAR(100),
                    invoice_date VARCHAR(100),
                    region VARCHAR(100),
                    state VARCHAR(100),
                    city VARCHAR(100),
                    beverage_brand VARCHAR(100),
                    days_to_deliver VARCHAR(100),
                    delivery_company VARCHAR(100),
                    price_per_unit VARCHAR(100),
                    units_sold VARCHAR(100),
                    total_sales VARCHAR(100),
                    operating_profit VARCHAR(100),
                    operating_margin VARCHAR(100)
                );
                """
                hook = PostgresHook(postgres_conn_id="postgres_local")
                hook.run(create_table_query)
                return df3
            except Exception as e:
                logging.error(f"❌ Error transforming mt sales data: {e}")
                raise e
            
        @task()
        def load_data_GT_to_postgres(df: pd.DataFrame):
            try:
                hook = PostgresHook(postgres_conn_id="postgres_local")
                hook.insert_rows(
                    table="distributor_orders",
                    rows=df.values.tolist(),
                    target_fields=df.columns.tolist(),
                    append=True,
                    #replace=True,
                )
            except Exception as e:
                print(f"❌ Error loading data to PostgreSQL: {e}")
                raise e
        @task()
        def load_data_MT_to_postgres(df: pd.DataFrame):
            try:
                hook = PostgresHook(postgres_conn_id="postgres_local")
                hook.insert_rows(
                    table="mt_sales",
                    rows=df.values.tolist(),
                    target_fields=df.columns.tolist(),
                    append=True,
                    #replace=True,
                )
            except Exception as e:
                print(f"❌ Error loading data to PostgreSQL: {e}")
                raise e
        
        extract_data = [extract_distributor_orders_data(),extract_route_sales_target(), extract_mt_sales_data()]
        transform_data = [create_table_gt_distributor_orders_data(extract_data[0],extract_data[1]), create_table_mt_sales_data(extract_data[2])]
        load_data = [load_data_GT_to_postgres(transform_data[0]), load_data_MT_to_postgres(transform_data[1])]

    
    @task()
    def end_sent_email_success_send_data_to_postgres():
        # logika cek data
        try:
            subject = "[Airflow] RTM Data Pipeline 🚀"
            body = """
            Hi Team,<br><br>
            The pipeline of RTM Data Pipeline Status:<br><br>
            <b>Success to insert order data to PostgreSQL WITH Table distributor_orders</b><br>
            Time: {time}<br><br>
            Regards,<br>
            Airflow Bot 🤖
            """.format(time=datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

            send_email_smtp(
                to=["reyhanfajarn13@gmail.com"],  # bisa multiple
                subject=subject,
                html_content=body,
                conn_id="gmail_smtp",  # connection ID yang kamu buat di UI
            )
        except Exception as e:
            print(f"❌ Error sending email: {e}")
            raise e
    
    # 🔗 Orchestration
    start = pipeline_start_to_send_email()
    insert_to_postgres = insert_data_to_postgres()
    end_send_to_postgres = end_sent_email_success_send_data_to_postgres()
    start >> insert_to_postgres >> end_send_to_postgres

rtm_data_pipeline()