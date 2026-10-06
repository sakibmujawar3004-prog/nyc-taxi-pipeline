# NYC Taxi Data Pipeline — Automated ETL with Python, MySQL & Apache Airflow

An end-to-end batch data pipeline that extracts NYC Yellow Taxi trip data, cleans and validates it using
Python/pandas, loads it into a MySQL database, and orchestrates the entire workflow using Apache Airflow.

## Architecture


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


## Key Engineering Challenges Solved
- Resolved a pandas/SQLAlchemy version incompatibility causing `to_sql()` failures under Airflow's pinned
  dependency constraints
- Diagnosed and fixed a cross-environment networking issue between Airflow (running in WSL/Ubuntu) and
  MySQL (running on Windows), including MySQL user permission configuration
- Structured the pipeline using the ETL pattern with independent, retryable Airflow tasks

## Data Source
[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)