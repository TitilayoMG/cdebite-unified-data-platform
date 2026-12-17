

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import (
    DatabricksRunNowOperator
)


from datetime import datetime

from extract import (
    spreadsheets_extraction,
    events_extraction,
    postgres_extraction
)

with DAG(
    dag_id="cdebite_data_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["cdebite", "unified_platform"],
) as dag:

    postgres_extract = PythonOperator(
        task_id="postgres_extraction",
        python_callable=postgres_extraction,
    )

    
    events_extract = PythonOperator(
        task_id="events_extraction",
        python_callable=events_extraction,
    )

    spreadsheets_extract = PythonOperator(
            task_id="spreadsheets_extraction",
            python_callable=spreadsheets_extraction,
        )

    postgres_ingestion = DatabricksRunNowOperator(
        task_id="postgres_ingestion",
        databricks_conn_id="databricks_default",
        job_id=--63291337030503,
    )

    events_ingestion = DatabricksRunNowOperator(
        task_id="events_ingestion",
        databricks_conn_id="databricks_default",
        job_id=YOUR_DATABRICKS_JOB_ID,
    )

    spreadsheets_ingestion = DatabricksRunNowOperator(
            task_id="spreadsheets_ingestion",
            databricks_conn_id="databricks_default",
            job_id=--63291337030503,
        )

    # Run tasks sequentially
postgres_extract >> postgres_ingestion
events_extract >> events_ingestion
spreadsheets_extract >> spreadsheets_ingestion


