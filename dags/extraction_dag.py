

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import (
    DatabricksRunNowOperator
)
from datetime import datetime

from extract import (
    spreadsheets_extract,
    events_extraction,
    postgres_extraction
)

with DAG(
    dag_id="cdebite_extraction",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["cdebite", "extraction"],
) as dag:

    postgres_task = PythonOperator(
        task_id="postgres_extraction",
        python_callable=postgres_extraction,
    )

    
    events_task = PythonOperator(
        task_id="events_extraction",
        python_callable=events_extraction,
    )

    spreadsheets_task = PythonOperator(
            task_id="spreadsheets_extraction",
            python_callable=spreadsheets_extract,
        )

    databricks_autoloader_task = DatabricksRunNowOperator(
        task_id="databricks_autoloader",
        databricks_conn_id="databricks_default",
        job_id=YOUR_DATABRICKS_JOB_ID,
    )

    # Run tasks sequentially
    postgres_task >> events_task >> spreadsheets_task >> databricks_autoloader_task