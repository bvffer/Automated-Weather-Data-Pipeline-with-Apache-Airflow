"""
weather_dag.py
--------------
Apache Airflow DAG for the Weather Data ETL Pipeline.

Pipeline stages:
    1. Extract  – Pull raw weather data from an external source (e.g. Open-Meteo API).
    2. Clean    – Validate, deduplicate, and normalise the raw data.
    3. Analyze  – Aggregate and derive metrics; write results to the analytics store.

NOTE: This file is a scaffold. Task bodies are intentionally empty.
      Add your implementation inside each task function when ready.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# ---------------------------------------------------------------------------
# Default arguments applied to every task in this DAG
# ---------------------------------------------------------------------------
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="weather_etl_pipeline",
    description="ETL pipeline for weather data: extract, clean, analyze",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["weather", "etl"],
) as dag:

    # -----------------------------------------------------------------------
    # Task 1 – Extract
    # Purpose : Fetch raw weather data and save it to data/raw/.
    # -----------------------------------------------------------------------
    def extract():
        """Placeholder: retrieve raw weather data from the source API."""
        pass  # TODO: implement extraction logic

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    # -----------------------------------------------------------------------
    # Task 2 – Clean
    # Purpose : Read raw data, apply cleaning rules, write to data/processed/.
    # -----------------------------------------------------------------------
    def clean():
        """Placeholder: clean and normalise the raw weather data."""
        pass  # TODO: implement cleaning logic

    clean_task = PythonOperator(
        task_id="clean",
        python_callable=clean,
    )

    # -----------------------------------------------------------------------
    # Task 3 – Analyze
    # Purpose : Compute aggregates / metrics and write to data/analytics/.
    # -----------------------------------------------------------------------
    def analyze():
        """Placeholder: run analysis and generate summary metrics."""
        pass  # TODO: implement analysis logic

    analyze_task = PythonOperator(
        task_id="analyze",
        python_callable=analyze,
    )

    # -----------------------------------------------------------------------
    # Task dependencies  (linear pipeline)
    # -----------------------------------------------------------------------
    extract_task >> clean_task >> analyze_task
