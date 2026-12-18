
# -------------------------
# Imports: Standard Library
# -------------------------
import logging
import json
import boto3
import os
import io
import psycopg2
from datetime import datetime, timezone
# from dotenv import load_dotenv
from airflow.sdk import Variable

import json
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook


# load_dotenv()

# ------------------------------------------------------------------
# Postgres Extract Function: Logger
# ------------------------------------------------------------------

region = Variable.get("REGION")
parameter_name = Variable.get("DB_SSM_PARAMETER")
# profile_name= Variable.get("AWS_PROFILE")

# ------------------------------------------------------------------
# GET SSM CREDENTIALS
# ------------------------------------------------------------------
logger = logging.getLogger(__name__)
# region = os.getenv("REGION")
# def get_ssm_credentials():
#     # parameter_name = os.getenv("DB_SSM_PARAMETER")
#     session = boto3.Session(
#         profile_name=profile_name,
#         region_name=region
#     )
#     ssm = session.client("ssm")
#     response = ssm.get_parameter(
#         Name=parameter_name,
#         WithDecryption=True
#     )
#     credentials = json.loads(
#         response["Parameter"]["Value"]
#     )

#     logger.info("Successfully retrieved PostgreSQL credentials")
#     return credentials

def get_ssm_credentials():
    hook = AwsBaseHook(
        aws_conn_id="cdebite-aws",
        client_type="ssm",
        region_name=region
    )
    ssm = hook.get_conn()

    response = ssm.get_parameter(
        Name=parameter_name,
        WithDecryption=True
    )
    credentials = json.loads(
        response["Parameter"]["Value"]
    )

    logger.info("Successfully retrieved PostgreSQL credentials")

    return credentials

# ------------------------------------------------------------------
# GET POSTGRES CONNECTION
# ------------------------------------------------------------------
def get_postgres_connection(credentials):
    logger.info("Establishing PostgreSQL connection")
    connection = psycopg2.connect(
        host=credentials["host"],
        port=credentials.get("port", 5432),
        database=credentials["database_name"],
        user=credentials["username"],
        password=credentials["password"],
        sslmode=credentials.get("sslmode", "require"),
        connect_timeout=30
    )
    logger.info("PostgreSQL connection established successfully")
    return connection


# ------------------------------------------------------------------
# UPLOAD TO S3
# ------------------------------------------------------------------
# def upload_to_s3(df, source, table, bucket, load_timestamp):
#     # s3_client = boto3.client("s3")
#     PROFILES_NAME=personal_unified-platform
#     session = boto3.Session(profile_name=PROFILES_NAME)
#     s3_client = session.client("s3", region_name=region)

#     parquet_buffer = io.BytesIO()

#     df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
#     file_size = parquet_buffer.getbuffer().nbytes

#     s3_key = f"raw/{source}/{table}/{table}_{load_timestamp}.parquet"
#     s3_client.put_object(
#         Bucket=bucket,
#         Key=s3_key,
#         Body=parquet_buffer.getvalue()
#     )
#     return s3_key, file_size

def upload_to_s3(df, source, table, bucket, load_timestamp):
    hook = AwsBaseHook(
        aws_conn_id="personal_unified-platform",
        client_type="s3",
        region_name=region
    )

    s3_client = hook.get_conn()

    parquet_buffer = io.BytesIO()

    df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
    file_size = parquet_buffer.getbuffer().nbytes

    s3_key = f"raw/{source}/{table}/{table}_{load_timestamp}.parquet"

    s3_client.put_object(
        Bucket=bucket,
        Key=s3_key,
        Body=parquet_buffer.getvalue()
    )

    return s3_key, file_size
# ------------------------------------------------------------------
# EXTRACT TABLE
# ------------------------------------------------------------------
def extract_table(connection, table, schema, columns, batch_size=5000):
    column_names = ", ".join(f'"{column}"' for column in columns)
    query = f'SELECT {column_names} FROM "{schema}"."{table}"'

    rows = []

    with connection.cursor(name=f"{table}_cursor") as cursor:
        cursor.itersize = batch_size
        cursor.execute(query)

        while batch := cursor.fetchmany(batch_size):
            rows.extend(batch)

    return rows

# ------------------------------------------------------------------
# CREATE TABLE METRICS
# ------------------------------------------------------------------
def create_table_metrics(
    table_name,
    row_count,
    columns,
    duration,
    file_size
):
    return {
        "table": table_name,
        "status": "success",
        "row_count": row_count,
        "column_count": len(columns),
        "columns": columns,
        "duration_seconds": round(duration, 3),
        "rows_per_second": round(
            row_count / duration, 2
        ) if duration > 0 else 0,
        "file_size_bytes": file_size,
        "ingestion_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }

