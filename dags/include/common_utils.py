


# include/incremental.py

import json
import logging
from datetime import datetime, timezone

import pandas as pd
from psycopg2 import sql
from airflow.sdk import Variable
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

# ------------------------------------------------------------------
# Airflow Variable
# ------------------------------------------------------------------
region = Variable.get("REGION")
WATERMARK_KEY = "watermarkfile/checkpoint.json"

logger = logging.getLogger(__name__)


hook = AwsBaseHook(aws_conn_id="personal_unified-platform", client_type="s3", region_name=region)
logger.info("AWS hook initialized")
s3_client = hook.get_conn()


def get_checkpoint(bucket):
    """Load the shared checkpoint file from S3."""
    
    try:
        response = s3_client.get_object(
            Bucket=bucket,
            Key=WATERMARK_KEY
        )

        return json.loads(
            response["Body"].read().decode("utf-8")
        )
    except Exception as exc:
        error_code = exc.response.get(
            "Error", {}
        ).get("Code")

        if error_code in ("NoSuchKey", "404"):
            logger.info("Checkpoint file does not exist. Initializing.")
            return {}

        raise

def get_watermark(checkpoint, source, table):
    """Retrieve a table's last processed watermark."""

    return checkpoint.get(source, {}).get(table)

# def save_watermark(bucket, checkpoint):
#     """Save the shared checkpoint file to S3."""
   
    # s3_client.put_object(
    #     Bucket=bucket,
    #     Key=WATERMARK_KEY,
    #     Body=json.dumps(
    #         checkpoint,
    #         indent=4
    #     ).encode("utf-8"),
    #     ContentType="application/json"
    # )

    # # logger.info("Checkpoint successfully saved: %s", WATERMARK_KEY)
    # logger.info(
    #     "Checkpoint file uploaded successfully: %s | Populated watermarks: %s",
    #     WATERMARK_KEY,
    #     sum(
    #         value is not None
    #         for source_tables in checkpoint.values()
    #         for value in source_tables.values()
    #     )
    # )
def save_watermark(bucket, checkpoint):
    """Save the shared checkpoint file to S3."""

    if not isinstance(checkpoint, dict):
        raise TypeError(
            f"Expected checkpoint dictionary, got {type(checkpoint).__name__}"
        )

    s3_client.put_object(
        Bucket=bucket,
        Key=WATERMARK_KEY,
        Body=json.dumps(
            checkpoint,
            indent=4
        ).encode("utf-8"),
        ContentType="application/json"
    )

    logger.info(
        "Checkpoint saved successfully: %s | Populated watermarks: %s",
        WATERMARK_KEY,
        sum(
            value is not None
            for source_tables in checkpoint.values()
            for value in source_tables.values()
        )
    )

def filter_incremental_data(df, watermark_column, watermark):
    """Filter a DataFrame using its configured watermark column."""

    if df.empty:
        return df

    df[watermark_column] = pd.to_datetime(
        df[watermark_column],
        utc=True,
        errors="coerce"
    )

    if watermark is None:
        return df.dropna(subset=[watermark_column])

    last_watermark = pd.to_datetime(watermark, utc=True)

    return df[
        df[watermark_column] > last_watermark
    ].copy()


def get_latest_watermark(df, watermark_column):
    """Get the maximum timestamp from successfully extracted data."""

    if df.empty:
        return None

    timestamps = pd.to_datetime(
        df[watermark_column],
        utc=True,
        errors="coerce"
    ).dropna()

    if timestamps.empty:
        return None

    return timestamps.max().isoformat()


def extract_postgres_incremental(
    connection,
    schema,
    table,
    columns,
    watermark_column,
    watermark
):
    """Extract only new or updated PostgreSQL records."""

    query = sql.SQL("SELECT {columns} FROM {schema}.{table}").format(
        columns=sql.SQL(", ").join(
            sql.Identifier(column) for column in columns
        ),
        schema=sql.Identifier(schema),
        table=sql.Identifier(table)
    )

    params = ()

    if watermark is not None:
        query += sql.SQL(" WHERE {column} > %s").format(
            column=sql.Identifier(watermark_column)
        )

        params = (pd.Timestamp(watermark).to_pydatetime(),)

    with connection.cursor() as cursor:
        cursor.execute(query, params)
        rows = cursor.fetchall()

    return pd.DataFrame(rows, columns=columns)