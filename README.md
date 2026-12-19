# NYC Taxi Data Pipeline — Automated ETL with Python, MySQL & Apache Airflow

An end-to-end batch data pipeline that extracts NYC Yellow Taxi trip data, cleans and validates it using
Python/pandas, loads it into a MySQL database, and orchestrates the entire workflow using Apache Airflow.

## Architecture

```
NYC TLC Parquet file (~3.5M rows)
        │
        ▼
Airflow DAG "taxi_pipeline" (@daily, 2 retries per task)
        │
        ├─ extract : read Parquet                       → temp_raw.parquet
        ├─ clean   : drop fare < 0, distance ≤ 0,
        │            passenger_count ≤ 0                → temp_clean.parquet
        └─ load    : pandas.to_sql() via SQLAlchemy
        │
        ▼
MySQL  taxi_project.taxi_trips_airflow  (~2.66M clean rows)
```

Airflow runs in WSL (Ubuntu) and MySQL runs on Windows; the DAG connects across the WSL network bridge.
Each task passes data to the next through an intermediate Parquet file, so a failed task can be retried on its own.

The pipeline is implemented as an Airflow DAG with three sequential tasks: `extract`, `clean`, and `load`,
with automatic retries and failure handling configured.

## Tech Stack
- **Python** (pandas, SQLAlchemy, PyMySQL)
- **MySQL** — data warehouse destination
- **Apache Airflow** — orchestration and scheduling
- **WSL (Ubuntu)** — Airflow runtime environment

## What it does
1. **Extract** — reads a monthly NYC Yellow Taxi trip record file (Parquet format, ~3.5M rows)
2. **Clean** — removes records with invalid fares (negative values), zero/negative trip distances, and
   zero passenger counts
3. **Load** — writes the cleaned dataset (~2.66M valid rows) into a MySQL table

## Folder Structure

```
nyc-taxi-pipeline/
├── dags/
│   └── taxi_pipeline.py                  # Airflow DAG: extract → clean → load
├── notebooks/
│   └── taxi_pipeline_exploration.ipynb   # exploration and first manual run of the ETL
├── .env.example                          # database and path settings (copy to .env)
├── .gitignore
└── README.md
```

The taxi data file is not in the repo (it is large). Download a monthly Yellow Taxi Parquet file from the
[NYC TLC site](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) into your data folder.

## How to run

1. Install Airflow, pandas, pyarrow, SQLAlchemy and PyMySQL in your Airflow environment.
2. Copy `.env.example` to `.env`, fill in your MySQL details, and load them in the shell that runs Airflow:
   `set -a; source .env; set +a`
3. Copy `dags/taxi_pipeline.py` into your Airflow `dags/` folder.
4. Start Airflow (`airflow standalone`) and trigger the `taxi_pipeline` DAG from the UI.

## Key Engineering Challenges Solved
- Resolved a pandas/SQLAlchemy version incompatibility causing `to_sql()` failures under Airflow's pinned
  dependency constraints
- Diagnosed and fixed a cross-environment networking issue between Airflow (running in WSL/Ubuntu) and
  MySQL (running on Windows), including MySQL user permission configuration
- Structured the pipeline using the ETL pattern with independent, retryable Airflow tasks

## Data Source
[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)