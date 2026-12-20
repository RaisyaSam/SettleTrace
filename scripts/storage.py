"""Wait for the local MinIO endpoint and create the development bucket."""

import os
import time
from urllib.parse import urlparse

import boto3
from botocore.exceptions import (
    ClientError,
    ConnectionClosedError,
    EndpointConnectionError,
)
from dotenv import load_dotenv

load_dotenv()
endpoint = os.environ["S3_ENDPOINT"]
if urlparse(endpoint).hostname not in ("localhost", "127.0.0.1"):
    raise SystemExit("make storage only initializes local MinIO")
client = boto3.client("s3", endpoint_url=endpoint)
bucket = os.environ["BUCKET"]
for attempt in range(30):
    try:
        if bucket not in {b["Name"] for b in client.list_buckets()["Buckets"]}:
            client.create_bucket(Bucket=bucket)
        client.head_bucket(Bucket=bucket)
        print(f"MinIO ready: {bucket}")
        break
    except (ConnectionClosedError, EndpointConnectionError, ClientError) as exc:
        if (
            isinstance(exc, ClientError)
            and exc.response["ResponseMetadata"]["HTTPStatusCode"] < 500
        ):
            raise
        if attempt == 29:
            raise
        time.sleep(1)
