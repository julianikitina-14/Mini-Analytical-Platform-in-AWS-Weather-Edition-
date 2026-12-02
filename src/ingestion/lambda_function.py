"""AWS Lambda entry point (ingestion option 1).

Event (all optional, defaults in weather_ingest.DEFAULTS):
    {"latitude": 44.804, "longitude": 20.4651,
     "start_date": "2025-06-01", "end_date": "2025-08-31"}

Environment: S3_BUCKET_NAME

Deploy weather_ingest.py together with this file (same zip); `requests`
comes from a Lambda layer, boto3 is in the Lambda runtime.

On failure the handler raises, so Step Functions marks the task as failed
(and can retry it) instead of continuing with stale data.
"""

import json
import os

import boto3
from weather_ingest import run_ingestion

s3 = boto3.client("s3")  # created once per container, reused across invocations


def lambda_handler(event, context):
    result = run_ingestion(event, os.environ.get("S3_BUCKET_NAME"), s3)
    print(json.dumps({"message": "weather data ingested", **result}))
    return result
