from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
from sqlalchemy import create_engine

DATA_DIR = "/home/Sakib/airflow-project/data"

def extract(**context):
    df = pd.read_parquet(f"{DATA_DIR}/yellow_tripdata_2025-02(1).parquet")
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

    engine = create_engine("mysql+pymysql://root:password@172.23.96.1/taxi_project")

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
