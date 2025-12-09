import os
"""
Module untuk fungsi-fungsi pemrosesan data yang digunakan oleh PythonOperator
"""
import pandas as pd
import logging
import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv

load_dotenv()

DB_USER = os.getenv('DB_USER')
DB_PASS = os.getenv('DB_PASS')
DB_HOST = os.getenv('DB_HOST')
DB_PORT = os.getenv('DB_PORT')
DB_NAME = os.getenv('DB_NAME')
TABLE_NAME = os.getenv('TABLE_NAME')

def process_csv_data_to_postgres(file_path):
    """
    Membaca file CSV 'distributor_orders_1000.csv' dan memuatnya ke tabel PostgreSQL lokal.
    """
    # Sesuaikan dengan koneksi PostgreSQL lokal Anda


    # Buat engine SQLAlchemy
    engine = create_engine(f'postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}')

    # Baca file Excel
    df = pd.read_csv(file_path)

    # Muat ke PostgreSQL (replace jika tabel sudah ada)
    df.to_sql(TABLE_NAME, engine, if_exists='replace', index=False)
    logging.info(f"Data berhasil dimuat ke tabel '{TABLE_NAME}' di PostgreSQL.")
