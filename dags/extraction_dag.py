
# -------------------------
# Imports: Airflow
# -------------------------
from airflow.providers.standard.operators.bash import BashOperator
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import (
    DatabricksRunNowOperator
)

# -------------------------
# Imports: Standard Library
# -------------------------
from datetime import datetime, timedelta

# -------------------------
# Custom imports
# -------------------------
from extract import (
    spreadsheets_extraction,
    events_extraction,
    postgres_extraction
)
from include.notification import on_failure_callback, on_retry_callback, on_success_callback

# -------------------------
# Default args for DAG
# -------------------------
default_args = {
    "owner": "madina",
    "depends_on_past": False,
    "email": ["modinatdataengineer@gmail.com", "tee.data.entry.001@gmail.com"],
    "email_on_failure": True,
    "email_on_retry": True,
    "on_success_callback":on_success_callback,
    "on_failure_callback":on_failure_callback,
    "on_retry_callback":on_retry_callback,
    "retries": 2,
    "retry_delay": timedelta(seconds=45),
}

# -------------------------
# DAG definition
# -------------------------    
with DAG(
    dag_id="cdebite_data_pipeline",
    start_date=datetime(2026, 12, 19),
    schedule="@daily",
    max_active_tasks=5,
    catchup=False,
    default_args=default_args,
    tags=["cdebite", "unified_platform"],
) as dag:

    # ------------------------------------------------------------------
    # EXTRACTION - Extract data from PostgreSQL
    # ------------------------------------------------------------------
    postgres_extract = PythonOperator(
        task_id="postgres_extraction",
        python_callable=postgres_extraction,
    )
    # ------------------------------------------------------------------
    # EXTRACTION - Extract data from event streams
    # ------------------------------------------------------------------
    events_extract = PythonOperator(
        task_id="events_extraction",
        python_callable=events_extraction,
    )
    # ------------------------------------------------------------------
    # EXTRACTION - Extract data from Google Sheets
    # ------------------------------------------------------------------
    spreadsheets_extract = PythonOperator(
            task_id="spreadsheets_extraction",
            python_callable=spreadsheets_extraction,
        )
    # ------------------------------------------------------------------
    # INGESTION - Load extracted postgres data into Databricks Bronze layer
    # ------------------------------------------------------------------
    postgres_ingestion = DatabricksRunNowOperator(
        task_id="postgres_ingestion",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.POSTGRES_INGESTION_JOB_ID }}",
    )
    # ------------------------------------------------------------------
    # INGESTION - Load extracted events stream data into Databricks Bronze layer
    # ------------------------------------------------------------------
    events_ingestion = DatabricksRunNowOperator(
        task_id="events_ingestion",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.EVENTS_INGESTION_JOB_ID }}",
    )
    # ------------------------------------------------------------------
    # INGESTION - Load extracted google sheets data into Databricks Bronze layer
    # ------------------------------------------------------------------
    spreadsheets_ingestion = DatabricksRunNowOperator(
            task_id="spreadsheets_ingestion",
            databricks_conn_id="databricks_default",
            job_id="{{ var.value.SPREADSHEETS_INGESTION_JOB_ID }}",
        )

    # ------------------------------------------------------------------
    # TRANSFORMATION - Build Silver and Gold models and execute dbt tests
    # ------------------------------------------------------------------
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="""
            set -o pipefail
            cd /opt/airflow/dbt/cdebite_dbt
            dbt build --debug 2>&1 | tee /tmp/dbt_build.log
        """,
    )

# ------------------------------------------------------------------
# PIPELINE EXECUTION
# ------------------------------------------------------------------
postgres_extract >> postgres_ingestion
events_extract >> events_ingestion
spreadsheets_extract >> spreadsheets_ingestion
[postgres_ingestion, events_ingestion, spreadsheets_ingestion] >> dbt_build


