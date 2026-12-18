
# -------------------------
# Imports: Standard Library
# -------------------------
import logging
import io
import os
# from dotenv import load_dotenv
from collections import defaultdict
from pathlib import PurePosixPath
import re  
from airflow.sdk import Variable
from include.postgres_connector import get_logger
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

logger = logging.getLogger(__name__)

# load_dotenv()
region = Variable.get("REGION")
# ------------------------------------------------------------------
#Postgres Extract Function: Logger
# ------------------------------------------------------------------
def get_s3_client():
    # region = os.getenv("REGION")
    # profile_name=os.getenv("AWS_PROFILE")
    logger.info("Initializing cdebite-platform AWS connection")
    hook = AwsBaseHook(
            aws_conn_id="cdebite-aws",
            client_type="s3",
            region_name=region
        )
    logger.info("AWS hook initialized")
    session = hook.get_conn()
    return session 

def list_parquet_files(s3_client, bucket, prefix):
    paginator = s3_client.get_paginator("list_objects_v2")
    files = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        files.extend(obj["Key"] for obj in page.get("Contents", []) if obj["Key"].endswith(".parquet"))

    return files


def read_parquet_file(s3_client, bucket, key):
    response = s3_client.get_object(
        Bucket=bucket,
        Key=key
    )

    return io.BytesIO(response["Body"].read())


def copy_s3_file(s3_client, source_bucket, source_key,
                 destination_bucket, destination_key):

    s3_client.copy_object(
        CopySource={
            "Bucket": source_bucket,
            "Key": source_key
        },
        Bucket=destination_bucket,
        Key=destination_key
    )


def extract_partition_metadata(source_key):
    path = PurePosixPath(source_key)
    match = re.search(
        r"year=(\d{4})/month=(\d{1,2})/day=(\d{1,2})/([^/]+\.parquet)$",
        source_key
    )

    if not match:
        raise ValueError(
            f"Invalid source partition path: {source_key}"
        )

    return {
        "year": int(match.group(1)),
        "month": int(match.group(2)),
        "day": int(match.group(3)),
        "filename": path.name
    }

def group_files_by_month(files):
    monthly_files = defaultdict(list)
    for source_key in files:

        try:
            metadata = extract_partition_metadata(source_key)
            year = metadata["year"]
            month = metadata["month"]

            monthly_files[(year, month)].append({
                "source_key": source_key,
                "metadata": metadata
            })

        except Exception:
            logger.exception(
                "Failed to extract partition metadata: %s",
                source_key
            )
    return monthly_files
