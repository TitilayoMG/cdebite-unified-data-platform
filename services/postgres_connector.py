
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
from dotenv import load_dotenv



load_dotenv()

# ------------------------------------------------------------------
# Postgres Extract Function: Logger
# ------------------------------------------------------------------
def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    return logger




# ------------------------------------------------------------------
# GET SSM CREDENTIALS
# ------------------------------------------------------------------
logger = get_logger(__name__)
region = os.getenv("REGION")
def get_ssm_credentials():
    parameter_name = os.getenv("DB_SSM_PARAMETER")
    session = boto3.Session(
        profile_name=os.getenv("AWS_PROFILE"),
        region_name=region
    )
    ssm = session.client("ssm")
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
def upload_to_s3(df, source, table, bucket, load_timestamp):
    # s3_client = boto3.client("s3")

    session = boto3.Session(profile_name=os.getenv("AWS_PERSONAL_PROFILE"))
    s3_client = session.client("s3", region_name=region)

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

