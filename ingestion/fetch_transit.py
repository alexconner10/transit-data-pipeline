import datetime
import json
import os
import sys
from dotenv import load_dotenv
import boto3
from botocore.exceptions import ClientError
import requests

load_dotenv()

# Public Transport for London (TfL) live bus vehicle arrivals
API_URL = "https://api.tfl.gov.uk/Line/24,73,38,149,55,11,25/Arrivals"


def get_r2_client():
    """Initializes S3 client configured for Cloudflare R2."""
    account_id = os.getenv("R2_ACCOUNT_ID")
    access_key = os.getenv("R2_ACCESS_KEY_ID")
    secret_key = os.getenv("R2_SECRET_ACCESS_KEY")

    if not all([account_id, access_key, secret_key]):
        raise ValueError(
            "Missing one or more R2 credentials in environment variables."
        )

    return boto3.client(
        "s3",
        endpoint_url=f"https://{account_id}.r2.cloudflarestorage.com",
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="auto",
    )


def fetch_telemetry():
    """Extracts live vehicle updates from the API."""
    print("Querying transit API...")
    try:
        response = requests.get(API_URL, timeout=30)
        response.raise_for_status()
        data = response.json()
        print(f"Successfully retrieved {len(data)} transit records.")
        return data
    except requests.RequestException as e:
        print(f"Network error while calling API: {e}", file=sys.stderr)
        sys.exit(1)


def upload_to_lake(data):
    """Writes raw JSON payload into date-partitioned Cloudflare R2 lake."""
    s3 = get_r2_client()
    bucket_name = os.getenv("R2_BUCKET_NAME", "transit-raw-lake")

    now = datetime.datetime.now(datetime.timezone.utc)
    partition_path = f"year={now.year}/month={now.month:02d}/day={now.day:02d}"
    filename = f"transit_snapshot_{now.strftime('%H%M%S')}.json"
    s3_key = f"telemetry/{partition_path}/{filename}"

    body = json.dumps(data)

    print(f"Uploading snapshot to s3://{bucket_name}/{s3_key} ...")
    try:
        s3.put_object(
            Bucket=bucket_name,
            Key=s3_key,
            Body=body,
            ContentType="application/json",
        )
        print("Upload complete!")
    except ClientError as e:
        print(f"Failed to upload to storage: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    records = fetch_telemetry()
    if records:
        upload_to_lake(records)