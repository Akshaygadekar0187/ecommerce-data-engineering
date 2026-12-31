
import os
import logging
from pathlib import Path

import boto3
from dotenv import load_dotenv
from botocore.exceptions import ClientError

# Load project environment variables
PROJECT_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROOT / ".env")

ENDPOINT = os.getenv("MINIO_ENDPOINT")
ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
SECRET_KEY = os.getenv("MINIO_SECRET_KEY")
BUCKET = os.getenv("MINIO_BUCKET")

GOLD_DIRECTORY = (
    PROJECT_ROOT / "storage/lake/gold_spark"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("MinIOUpload")


def create_minio_client():

    if not all([ENDPOINT, ACCESS_KEY, SECRET_KEY, BUCKET]):
        raise ValueError("MinIO configuration missing from .env")

    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY
    )


def upload_gold_data():

    logger.info("Starting Spark Gold upload")

    client = create_minio_client()

    # Verify bucket exists
    try:
        client.head_bucket(Bucket=BUCKET)
    except ClientError as error:
        raise RuntimeError(
            f"Cannot access MinIO bucket {BUCKET}: {error}"
        )

    if not GOLD_DIRECTORY.exists():
        raise FileNotFoundError("Spark Gold directory not found")

    parquet_files = list(
        GOLD_DIRECTORY.rglob("*.parquet")
    )

    if not parquet_files:
        raise FileNotFoundError("No Parquet files found")

    uploaded = 0

    for file_path in parquet_files:

        relative_path = file_path.relative_to(
            GOLD_DIRECTORY
        )

        object_key = (
            f"gold_spark/{relative_path.as_posix()}"
        )

        logger.info(f"Uploading {object_key}")

        client.upload_file(
            str(file_path),
            BUCKET,
            object_key
        )

        uploaded += 1

    logger.info(
        f"Upload completed. Total files: {uploaded}"
    )


if __name__ == "__main__":

    try:
        upload_gold_data()

    except Exception:
        logger.exception("MinIO upload failed")
        raise
