
import logging
import json
import boto3
import os
import psycopg2
from psycopg2 import sql

from dotenv import load_dotenv



load_dotenv()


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






logger = get_logger(__name__)


def get_ssm_credentials():
    region = os.getenv("REGION")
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


import io

def upload_to_s3(df, source, table, bucket):

    s3_client = boto3.client("s3")

    parquet_buffer = io.BytesIO()

    df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
    file_size = parquet_buffer.getbuffer().nbytes

    s3_key = f"raw/{source}/{table}/{table}.parquet"

    s3_client.put_object(
        Bucket=bucket,
        Key=s3_key,
        Body=parquet_buffer.getvalue()
    )

    return s3_key, file_size


# def get_table_columns(connection, table_name, schema="public"):

#     query = """
#         SELECT column_name, data_type, ordinal_position
#         FROM information_schema.columns
#         WHERE table_schema = %s
#         AND LOWER(table_name) = LOWER(%s)
#         ORDER BY ordinal_position;
#     """
#     with connection.cursor() as cursor:
#         cursor.execute(query, (schema, table_name))
#         columns = cursor.fetchall()

#     if not columns:
#         raise ValueError(
#             f"Table {schema}.{table_name} does not exist"
#         )

#     return [
#         {
#             "column_name": column[0],
#             "data_type": column[1],
#             "position": column[2]
#         }
#         for column in columns
#     ]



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

def extract_table_2(connection, table, schema, columns):
    column_names = ", ".join(
        f'"{column}"' for column in columns
    )
    query = f'''
        SELECT {column_names}
        FROM "{schema}"."{table}"
    '''
    with connection.cursor() as cursor:
        cursor.execute(query)
        rows = cursor.fetchall()
    return rows



from datetime import datetime, timezone

def create_table_metrics(
    table_name,
    row_count,
    columns,
    null_counts,
    duration,
    file_size
):

    return {
        "table": table_name,
        "status": "success",
        "row_count": row_count,
        "column_count": len(columns),
        "columns": columns,
        "null_counts": null_counts,
        "duration_seconds": round(duration, 3),
        "rows_per_second": round(
            row_count / duration, 2
        ) if duration > 0 else 0,
        "file_size_bytes": file_size,
        "ingestion_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }


