"""ECS Fargate entry point (ingestion option 2).

Parameters come from environment variables, which the Step Functions
state machine sets per run through ContainerOverrides:
    S3_BUCKET_NAME (required), LATITUDE, LONGITUDE, START_DATE, END_DATE

Exit code 0 = success, 1 = failure (Step Functions then fails the task).
"""

import json
import os
import sys

import boto3
from weather_ingest import IngestionError, run_ingestion


def main() -> int:
    params = {
        "latitude": os.environ.get("LATITUDE"),
        "longitude": os.environ.get("LONGITUDE"),
        "start_date": os.environ.get("START_DATE"),
        "end_date": os.environ.get("END_DATE"),
    }
    try:
        result = run_ingestion(params, os.environ.get("S3_BUCKET_NAME"), boto3.client("s3"))
    except IngestionError as exc:
        print(json.dumps({"level": "error", "message": str(exc)}), file=sys.stderr)
        return 1
    print(json.dumps({"message": "weather data ingested", **result}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
