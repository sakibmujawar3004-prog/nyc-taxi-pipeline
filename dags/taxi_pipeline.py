from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
from urllib.parse import quote_plus

import pandas as pd
from sqlalchemy import create_engine

# Paths and database settings come from environment variables (see .env.example),
# so no credentials are stored in the code.
DATA_DIR = os.environ.get("TAXI_DATA_DIR", "/home/Sakib/airflow-project/data")
SOURCE_FILE = os.environ.get("TAXI_SOURCE_FILE", "yellow_tripdata_2025-02.parquet")

MYSQL_USER = os.environ.get("MYSQL_USER", "root")
MYSQL_PASSWORD = os.environ.get("MYSQL_PASSWORD", "")
MYSQL_HOST = os.environ.get("MYSQL_HOST", "localhost")
MYSQL_DB = os.environ.get("MYSQL_DB", "taxi_project")


def get_engine():
    url = f"mysql+pymysql://{MYSQL_USER}:{quote_plus(MYSQL_PASSWORD)}@{MYSQL_HOST}/{MYSQL_DB}"
    return create_engine(url)

def extract(**context):
    df = pd.read_parquet(f"{DATA_DIR}/{SOURCE_FILE}")
    df.to_parquet(f"{DATA_DIR}/temp_raw.parquet")
    print(f"Extracted {len(df)} rows")

def clean(**context):
    df = pd.read_parquet(f"{DATA_DIR}/temp_raw.parquet")
    df_clean = df[
        (df["fare_amount"] >= 0) &
        (df["trip_distance"] > 0) &
        (df["passenger_count"] > 0)
    ]
    df_clean.to_parquet(f"{DATA_DIR}/temp_clean.parquet")
    print(f"Cleaned data: {len(df_clean)} rows remain")

def load(**context):

    df_clean = pd.read_parquet(f"{DATA_DIR}/temp_clean.parquet")

    engine = get_engine()

    df_clean.to_sql("taxi_trips_airflow", con=engine, if_exists="replace", index=False)

    print(f"Loaded {len(df_clean)} rows into MySQL")


default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2)
}

with DAG(
    dag_id="taxi_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args
) as dag:

    extract_task = PythonOperator(task_id="extract", python_callable=extract)
    clean_task = PythonOperator(task_id="clean", python_callable=clean)
    load_task = PythonOperator(task_id="load", python_callable=load)

    extract_task >> clean_task >> load_task
