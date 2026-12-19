

from airflow.utils.email import send_email
from datetime import datetime


EMAIL_TO = ["modinatdataengineer@gmail.com"]


def send_alert(context, status):
    task_instance = context["task_instance"]
    dag_id = task_instance.dag_id
    task_id = task_instance.task_id
    execution_date = context.get("logical_date")
    log_url = task_instance.log_url

    subject = f"[{status}] Airflow DAG: {dag_id}"

    html_content = f"""
    <h3>Airflow Pipeline {status}</h3>

    <p><b>DAG:</b> {dag_id}</p>
    <p><b>Task:</b> {task_id}</p>
    <p><b>Execution Date:</b> {execution_date}</p>
    <p><b>Run ID:</b> {context.get('run_id')}</p>
    <p><b>Try Number:</b> {task_instance.try_number}</p>
    <p><b>Log URL:</b> <a href="{log_url}">View Task Logs</a></p>

    <p><b>Timestamp:</b> {datetime.now()}</p>
    """

    send_email(
        to=EMAIL_TO,
        subject=subject,
        html_content=html_content
    )


def on_success_callback(context):
    send_alert(context, "SUCCESS")


def on_failure_callback(context):
    send_alert(context, "FAILURE")


def on_retry_callback(context):
    send_alert(context, "RETRY")