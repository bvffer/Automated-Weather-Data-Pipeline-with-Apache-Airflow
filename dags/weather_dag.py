"""Daily weather pipeline: extract, clean, analyze, then forecast the next 7 days.

This file only defines the schedule and the order. The work is in weather_etl/.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from weather_etl.analyze import analyze
from weather_etl.clean import clean
from weather_etl.extract import extract
from weather_etl.forecast import predict_week

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="weather_etl_pipeline",
    description="ETL + forecast pipeline for weather data: extract, clean, analyze, predict",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["weather", "etl"],
) as dag:
    extract_task = PythonOperator(task_id="extract", python_callable=extract)
    clean_task = PythonOperator(task_id="clean", python_callable=clean)
    analyze_task = PythonOperator(task_id="analyze", python_callable=analyze)
    predict_week_task = PythonOperator(task_id="predict_week", python_callable=predict_week)

    extract_task >> clean_task >> analyze_task >> predict_week_task
