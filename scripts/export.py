import boto3, os, tempfile
from pathlib import Path
from pipeline import ROOT, duckdb

s3 = boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT") or None)
with tempfile.TemporaryDirectory() as temp, duckdb.connect(
    str(ROOT / "bank.db"), read_only=True
) as c:
    for name in [
        "silver_payments",
        "silver_accounts",
        "silver_merchants",
        "silver_merchant_sales",
        "silver_reference",
        "payment_revisions",
        "files",
    ]:
        path = Path(temp) / (name + ".parquet")
        c.table(name).write_parquet(str(path))
        s3.upload_file(str(path), os.environ["BUCKET"], "exports/" + path.name)
