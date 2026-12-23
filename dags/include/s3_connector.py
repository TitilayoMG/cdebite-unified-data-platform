# -------------------------
# Imports: Standard Library
# -------------------------
import logging
import io
from collections import defaultdict
from pathlib import PurePosixPath
import re

# -------------------------
# Imports: Airflow
# -------------------------
from airflow.sdk import Variable
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook


logger = logging.getLogger(__name__)

region = Variable.get("REGION")


# ------------------------------------------------------------------
# Postgres Extract Function: Logger
# ------------------------------------------------------------------
def get_s3_client():
    logger.info("Initializing cdebite-platform AWS connection")
    hook = AwsBaseHook(aws_conn_id="cdebite-aws", client_type="s3", region_name=region)
    logger.info("AWS hook initialized")
    session = hook.get_conn()
    return session


def list_parquet_files(s3_client, bucket, prefix):
    paginator = s3_client.get_paginator("list_objects_v2")
    files = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        files.extend(
            obj["Key"]
            for obj in page.get("Contents", [])
            if obj["Key"].endswith(".parquet")
        )

    return files


def read_parquet_file(s3_client, bucket, key):
    response = s3_client.get_object(Bucket=bucket, Key=key)
    return io.BytesIO(response["Body"].read())


def extract_partition_metadata(source_key):
    path = PurePosixPath(source_key)
    match = re.search(
        r"year=(\d{4})/month=(\d{1,2})/day=(\d{1,2})/([^/]+\.parquet)$", source_key
    )

    if not match:
        raise ValueError(f"Invalid source partition path: {source_key}")
    
    year, month, day, original_filename = match.groups()
    
    filename = f"year_{year}_month_{month}_day_{day}_{original_filename}"
    
    return {
        "year": int(match.group(1)),
        "month": int(match.group(2)),
        "day": int(match.group(3)),
        "filename": filename,
    }


# def group_files_by_month(files):
#     monthly_files = defaultdict(list)
#     for source_key in files:
#         try:
#             metadata = extract_partition_metadata(source_key)
#             year = metadata["year"]
#             month = metadata["month"]
#             filename = metadata["filename"]

#             monthly_files[(year, month, filename)].append(
#                 {"source_key": source_key, "metadata": metadata}
#             )

#         except Exception:
#             logger.exception("Failed to extract partition metadata: %s", source_key)
#     return monthly_files



def upload_eventsfiles_to_s3(df, source, table, bucket, load_timestamp, filename):
    hook = AwsBaseHook(
        aws_conn_id="personal_unified-platform", client_type="s3", region_name=region
    )
    s3_client = hook.get_conn()
    parquet_buffer = io.BytesIO()

    df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
    file_size = parquet_buffer.getbuffer().nbytes

    s3_key = f"raw/{source}/{table}/{filename}_{load_timestamp}.parquet"
    s3_client.put_object(Bucket=bucket, Key=s3_key, Body=parquet_buffer.getvalue())

    return s3_key, file_size