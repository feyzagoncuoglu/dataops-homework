"""
Upload dirty_store_transactions.csv to RustFS (data-generator alternative to manual upload).

    pip install boto3
    RUSTFS_ACCESS_KEY=... RUSTFS_SECRET_KEY=... python scripts/upload_to_rustfs.py

From the host machine use RUSTFS_ENDPOINT=http://localhost:9000 (default).
"""
import os
import urllib.request

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

URL = ("https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/"
       "dirty_store_transactions.csv")
BUCKET = "dataops-bronze"
KEY = "raw/dirty_store_transactions.csv"


def main():
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("RUSTFS_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    try:
        s3.head_bucket(Bucket=BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=BUCKET)
        print(f"Created bucket {BUCKET}")

    with urllib.request.urlopen(URL) as resp:
        body = resp.read()
    s3.put_object(Bucket=BUCKET, Key=KEY, Body=body, ContentType="text/csv")
    size = s3.head_object(Bucket=BUCKET, Key=KEY)["ContentLength"]
    print(f"Uploaded s3://{BUCKET}/{KEY} ({size} bytes)")


if __name__ == "__main__":
    main()
