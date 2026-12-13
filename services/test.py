



import boto3
import io


def get_s3_client():
    return boto3.client("s3", region_name="eu-central-1")


def list_parquet_files(s3_client, bucket, prefix):
    paginator = s3_client.get_paginator("list_objects_v2")
    files = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        files.extend(obj["Key"] for obj in page.get("Contents", []) if obj["Key"].endswith(".parquet"))

    return files


def read_parquet_file(s3_client, bucket, key):
    response = s3_client.get_object(Bucket=bucket, Key=key)
    return io.BytesIO(response["Body"].read())


def copy_s3_file(s3_client, source_bucket, source_key, destination_bucket, destination_key):
    s3_client.copy_object(CopySource={"Bucket": source_bucket, "Key": source_key}, Bucket=destination_bucket, Key=destination_key)

















import os
import logging
import pandas as pd

from dotenv import load_dotenv
from services.s3_connector import get_s3_client, list_parquet_files, read_parquet_file, copy_s3_file
from utils.logger import get_logger


load_dotenv()

logger = get_logger("s3_extraction")

SOURCE_BUCKET = os.getenv("SOURCE_BUCKET")
DESTINATION_BUCKET = os.getenv("DESTINATION_BUCKET")

APP_EVENTS_PREFIX = os.getenv("APP_EVENTS_PREFIX")
DRIVER_GPS_PINGS_PREFIX = os.getenv("DRIVER_GPS_PINGS_PREFIX")
DESTINATION_PREFIX = os.getenv("DESTINATION_PREFIX")


def events_extraction():

    s3_client = get_s3_client()

    entities = {
        "app_events": APP_EVENTS_PREFIX,
        "driver_gps_pings": DRIVER_GPS_PINGS_PREFIX
    }

    for entity, prefix in entities.items():

        logger.info("Extracting entity: %s", entity)

        files = list_parquet_files(s3_client, SOURCE_BUCKET, prefix)

        logger.info("Found %s Parquet files for %s", len(files), entity)

        for source_key in files:

            try:
                parquet_buffer = read_parquet_file(s3_client, SOURCE_BUCKET, source_key)
                df = pd.read_parquet(parquet_buffer, engine="pyarrow")

                logger.info("Entity: %s | File: %s", entity, source_key)
                logger.info("Rows: %s | Columns: %s", len(df), len(df.columns))
                logger.info("Column names: %s", df.columns.tolist())
                logger.info("Data types: %s", df.dtypes.astype(str).to_dict())
                logger.info("Sample records: %s", df.head(5).to_dict(orient="records"))

                destination_key = DESTINATION_PREFIX + source_key.split("cdebite/", 1)[-1]

                copy_s3_file(s3_client, SOURCE_BUCKET, source_key, DESTINATION_BUCKET, destination_key)

                logger.info("Successfully copied %s to %s", source_key, destination_key)

            except Exception:
                logger.exception("Failed to process %s", source_key)


if __name__ == "__main__":
    events_extraction()
