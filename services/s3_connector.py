




import boto3
import io
import os
from dotenv import load_dotenv



load_dotenv()

def get_s3_client_2():
    session = boto3.Session(profile_name="cdebite-platform")
    return session.client("s3", region_name="eu-central-1")


def get_s3_client():
    region = os.getenv("REGION")
    profile_name=os.getenv("AWS_PROFILE")
    session = boto3.Session(
        profile_name=profile_name
        )
    return session.client('s3', region_name=region)

# def list_parquet_files(s3_client, bucket, prefix):
#     response = s3_client.list_objects_v2(
#         Bucket=bucket,
#         Prefix=prefix
#     )

#     return [
#         obj["Key"]
#         for obj in response.get("Contents", [])
#         if obj["Key"].endswith(".parquet")
#     ]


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
