
import os
from pathlib import Path

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

endpoint = os.getenv("MINIO_ENDPOINT")
access_key = os.getenv("MINIO_ACCESS_KEY")
secret_key = os.getenv("MINIO_SECRET_KEY")
bucket = os.getenv("MINIO_BUCKET")

if not all([endpoint, access_key, secret_key, bucket]):
    raise ValueError("Missing MinIO settings in .env")

s3 = boto3.client(
    "s3",
    endpoint_url=endpoint,
    aws_access_key_id=access_key,
    aws_secret_access_key=secret_key,
    region_name="us-east-1"
)

# Create bucket if it does not already exist.
try:
    s3.head_bucket(Bucket=bucket)
except ClientError as error:
    code = error.response.get("Error", {}).get("Code", "")
    if code in ("404", "NoSuchBucket", "NotFound"):
        s3.create_bucket(Bucket=bucket)
    else:
        raise

layers = {
    "silver": Path("storage/lake/silver"),
    "gold": Path("storage/lake/gold")
}

for layer_name, folder in layers.items():
    if not folder.exists():
        print(f"Folder not found: {folder}")
        continue

    for file_path in folder.rglob("*"):
        if not file_path.is_file():
            continue

        relative_path = file_path.relative_to(folder)
        object_key = f"{layer_name}/{relative_path.as_posix()}"

        s3.upload_file(
            str(file_path),
            bucket,
            object_key
        )

        print(f"Uploaded: {object_key}")

print("MinIO upload completed!")
