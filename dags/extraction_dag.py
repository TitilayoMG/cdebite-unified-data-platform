
from airflow.providers.standard.operators.bash import BashOperator
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import (
    DatabricksRunNowOperator
)
from airflow.sdk import Variable

from datetime import datetime

from extract import (
    spreadsheets_extraction,
    events_extraction,
    postgres_extraction
)

POSTGRES_INGESTION_JOB_ID = Variable.get("POSTGRES_INGESTION_JOB_ID")

    
with DAG(
    dag_id="cdebite_data_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    max_active_tasks=5,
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
        job_id="{{ var.value.POSTGRES_INGESTION_JOB_ID }}",
    )

    events_ingestion = DatabricksRunNowOperator(
        task_id="events_ingestion",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.EVENTS_INGESTION_JOB_ID }}",
    )

    spreadsheets_ingestion = DatabricksRunNowOperator(
            task_id="spreadsheets_ingestion",
            databricks_conn_id="databricks_default",
            job_id="{{ var.value.SPREADSHEETS_INGESTION_JOB_ID }}",
        )

    # dbt_build = BashOperator(
    #     task_id="dbt_build",
    #     bash_command="""
    #         cd /opt/airflow/dbt/cdebite_dbt &&
    #         dbt build
    #     """,
    # )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="""
            set -o pipefail
            cd /opt/airflow/dbt/cdebite_dbt
            dbt build --debug 2>&1 | tee /tmp/dbt_build.log
        """,
    )

    # Run tasks sequentially
postgres_extract >> postgres_ingestion
events_extract >> events_ingestion
spreadsheets_extract >> spreadsheets_ingestion
[postgres_ingestion, events_ingestion, spreadsheets_ingestion] >> dbt_build


