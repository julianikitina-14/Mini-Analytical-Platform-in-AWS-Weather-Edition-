"""Shared ingestion logic: Open-Meteo Archive API -> raw JSON in S3.

Used by both entry points:
  * lambda_function.py  (AWS Lambda)
  * ecs_app.py          (Docker container on ECS Fargate)

Every failure raises an exception, so whatever runs this (Lambda, ECS,
Step Functions) sees a failed task instead of a "successful" run that
returned an error message.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date

import requests

API_URL = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "rain",
    "snowfall",
    "snow_depth",
    "surface_pressure",
    "wind_speed_10m",
]
REQUEST_TIMEOUT_SECONDS = 60

# Defaults: Belgrade, summer 2025 (the period shown in the dashboard).
DEFAULTS = {
    "latitude": 44.804,
    "longitude": 20.4651,
    "start_date": "2025-06-01",
    "end_date": "2025-08-31",
}


class IngestionError(Exception):
    """Invalid input, or the API / S3 step failed."""


class WeatherApiError(IngestionError):
    """The Open-Meteo API call failed (network, HTTP error, bad JSON). Worth retrying."""


@dataclass(frozen=True)
class IngestionRequest:
    latitude: float
    longitude: float
    start_date: str
    end_date: str

    @classmethod
    def from_mapping(cls, values: dict | None) -> "IngestionRequest":
        """Build a request from an event / env-style mapping, filling defaults and validating."""
        merged = {**DEFAULTS, **{k: v for k, v in (values or {}).items() if v not in (None, "")}}
        try:
            req = cls(
                latitude=float(merged["latitude"]),
                longitude=float(merged["longitude"]),
                start_date=str(merged["start_date"]),
                end_date=str(merged["end_date"]),
            )
        except (TypeError, ValueError) as exc:
            raise IngestionError(f"latitude/longitude must be numbers: {exc}") from exc
        req.validate()
        return req

    def validate(self) -> None:
        if not -90 <= self.latitude <= 90:
            raise IngestionError(f"latitude out of range: {self.latitude}")
        if not -180 <= self.longitude <= 180:
            raise IngestionError(f"longitude out of range: {self.longitude}")
        try:
            start = date.fromisoformat(self.start_date)
            end = date.fromisoformat(self.end_date)
        except ValueError as exc:
            raise IngestionError(f"dates must be YYYY-MM-DD: {exc}") from exc
        if start > end:
            raise IngestionError(f"start_date {start} is after end_date {end}")

    def s3_key(self, prefix: str = "raw") -> str:
        """One object per request, so runs never overwrite each other's raw data."""
        return (
            f"{prefix}/latitude={self.latitude}/longitude={self.longitude}/"
            f"{self.start_date}_{self.end_date}.json"
        )


def fetch_weather(req: IngestionRequest, session: requests.Session | None = None) -> dict:
    """Call the Open-Meteo Archive API and return the raw JSON, unchanged."""
    params = {
        "latitude": req.latitude,
        "longitude": req.longitude,
        "start_date": req.start_date,
        "end_date": req.end_date,
        "hourly": ",".join(HOURLY_VARIABLES),
        "timezone": "auto",  # local time of the requested location
    }
    http = session or requests
    try:
        response = http.get(API_URL, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
        data = response.json()
    except requests.RequestException as exc:
        raise WeatherApiError(f"Open-Meteo request failed: {exc}") from exc
    except ValueError as exc:
        raise WeatherApiError(f"Open-Meteo returned invalid JSON: {exc}") from exc

    hourly = data.get("hourly") or {}
    if not hourly.get("time"):
        raise WeatherApiError(f"Open-Meteo returned no hourly data: {str(data)[:300]}")
    return data


def upload_json(s3_client, bucket: str, key: str, data: dict) -> None:
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(data).encode("utf-8"),
        ContentType="application/json",
    )


def run_ingestion(values: dict | None, bucket: str, s3_client, session=None) -> dict:
    """Validate -> fetch -> upload. Returns a small summary for logs / Step Functions."""
    if not bucket:
        raise IngestionError("S3 bucket name is not set (S3_BUCKET_NAME)")
    req = IngestionRequest.from_mapping(values)
    data = fetch_weather(req, session=session)
    key = req.s3_key()
    upload_json(s3_client, bucket, key, data)
    return {
        "bucket": bucket,
        "key": key,
        "hours": len(data["hourly"]["time"]),
        "latitude": req.latitude,
        "longitude": req.longitude,
        "start_date": req.start_date,
        "end_date": req.end_date,
    }
