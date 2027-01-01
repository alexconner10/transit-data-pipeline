import datetime
import io
import json
import sys

import requests
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

load_dotenv()

WEATHER_URL = (
    "https://api.open-meteo.com/v1/forecast"
    "?latitude=51.5074&longitude=-0.1278"
    "&current=temperature_2m,precipitation,rain,weather_code,wind_speed_10m"
    "&timezone=UTC"
)
UC_VOLUME_WEATHER = "/Volumes/workspace/transit_bronze/landing/weather"


def fetch_weather() -> dict:
    print("Querying Open-Meteo API for London...")
    try:
        resp = requests.get(WEATHER_URL, timeout=30)
        resp.raise_for_status()
        return resp.json()
    except requests.RequestException as e:
        print(f"Weather API error: {e}", file=sys.stderr)
        sys.exit(1)


def upload_to_unity_catalog(data: dict) -> None:
    now = datetime.datetime.now(datetime.timezone.utc)
    rel_path = (
        f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
        f"weather_{now.strftime('%H%M%S')}.json"
    )
    target = f"{UC_VOLUME_WEATHER}/{rel_path}"

    w = WorkspaceClient()
    w.files.upload(target, io.BytesIO(json.dumps(data).encode("utf-8")), overwrite=True)
    print(f"Uploaded weather snapshot to {target}")


if __name__ == "__main__":
    weather = fetch_weather()
    upload_to_unity_catalog(weather)