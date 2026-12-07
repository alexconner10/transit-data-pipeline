import datetime
import io
import json
import os
import sys

import boto3
import requests
from botocore.exceptions import BotoCoreError, ClientError
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError
from dotenv import load_dotenv

load_dotenv()

API_URL = "https://api.tfl.gov.uk/Line/24,73,38,149,55,11,25/Arrivals"
UC_VOLUME_BASE = "/Volumes/workspace/transit_bronze/landing/telemetry"


def fetch_telemetry() -> list[dict]:
    """Extracts live vehicle updates from the TfL API."""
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


def upload_to_r2(body: str, s3_key: str) -> None:
    """Archives raw JSON payload to Cloudflare R2 cold storage."""
    s3 = boto3.client(
        "s3",
        endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )
    bucket_name = os.getenv("R2_BUCKET_NAME", "transit-raw-lake")
    s3.put_object(
        Bucket=bucket_name,
        Key=s3_key,
        Body=body,
        ContentType="application/json",
    )
    print(f"Archived backup to s3://{bucket_name}/{s3_key}")


def upload_to_unity_catalog(body: str, relative_path: str) -> None:
    """Uploads raw JSON snapshot into a Databricks Unity Catalog Managed Volume."""
    w = WorkspaceClient()
    target_path = f"{UC_VOLUME_BASE}/{relative_path}"
    w.files.upload(target_path, io.BytesIO(body.encode("utf-8")), overwrite=True)
    print(f"Uploaded snapshot to {target_path}")


if __name__ == "__main__":
    records = fetch_telemetry()
    if records:
        now = datetime.datetime.now(datetime.UTC)
        partition_path = f"year={now.year}/month={now.month:02d}/day={now.day:02d}"
        filename = f"transit_snapshot_{now.strftime('%H%M%S')}.json"
        relative_path = f"{partition_path}/{filename}"
        payload = json.dumps(records)

        try:
            upload_to_r2(payload, f"telemetry/{relative_path}")
            upload_to_unity_catalog(payload, relative_path)
        except (ClientError, BotoCoreError, DatabricksError) as e:
            print(f"Storage upload failed: {e}", file=sys.stderr)
            sys.exit(1)