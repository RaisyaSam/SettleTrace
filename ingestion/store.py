import os, hashlib, shutil
from pathlib import Path


def archive(path, root, key):
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    key = f"bronze/{key}/{digest}.parquet"
    dest = root / key
    dest.parent.mkdir(parents=True, exist_ok=True)
    if os.getenv("STORE", "minio") != "file":
        import boto3
        from botocore.exceptions import ClientError

        s = boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT") or None)
        bucket = os.environ["BUCKET"]
        try:
            s.put_object(
                Bucket=bucket, Key=key, Body=path.read_bytes(), IfNoneMatch="*"
            )
        except ClientError as e:
            if e.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
        if not dest.exists():
            s.download_file(bucket, key, str(dest))
    elif not dest.exists():
        shutil.copyfile(path, dest)
    if hashlib.sha256(dest.read_bytes()).hexdigest() != digest:
        raise ValueError("checksum failure")
    return dest, digest
