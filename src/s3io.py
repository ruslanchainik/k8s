import os

import boto3
from botocore.config import Config

import config


def client():
    return boto3.client(
        "s3",
        endpoint_url=config.S3_ENDPOINT,
        aws_access_key_id=config.S3_ACCESS_KEY,
        aws_secret_access_key=config.S3_SECRET_KEY,
        region_name=config.S3_REGION,
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 3}),
    )


def object_size(s3, bucket=config.BUCKET, key=config.KEY) -> int:
    return s3.head_object(Bucket=bucket, Key=key)["ContentLength"]


def get_range(s3, start: int, end: int, bucket=config.BUCKET, key=config.KEY) -> bytes:
    resp = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes={start}-{end}")
    return resp["Body"].read()


def upload_results(s3, paths: list[str], method: str) -> list[str]:
    keys = []
    for path in paths:
        key = f"{config.RESULTS_PREFIX}/{method}/{os.path.basename(path)}"
        s3.upload_file(path, config.BUCKET, key)
        keys.append(f"s3://{config.BUCKET}/{key}")
    return keys
