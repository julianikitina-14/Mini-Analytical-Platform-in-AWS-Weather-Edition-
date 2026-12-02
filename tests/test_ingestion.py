import json

import boto3
import pytest
import requests
import weather_ingest as wi
from moto import mock_aws

BUCKET = "test-weather-bucket"
SAMPLE = {
    "latitude": 44.8,
    "longitude": 20.46,
    "hourly": {"time": ["2025-06-01T00:00", "2025-06-01T01:00"], "temperature_2m": [20.1, 19.8]},
}


class FakeResponse:
    def __init__(self, payload=None, status=200, bad_json=False):
        self.payload, self.status, self.bad_json = payload, status, bad_json

    def raise_for_status(self):
        if self.status >= 400:
            raise requests.HTTPError(f"{self.status} error")

    def json(self):
        if self.bad_json:
            raise ValueError("not json")
        return self.payload


class FakeSession:
    def __init__(self, response=None, exc=None):
        self.response, self.exc, self.calls = response, exc, []

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": params, "timeout": timeout})
        if self.exc:
            raise self.exc
        return self.response


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        yield client


def test_defaults_are_used_and_valid():
    req = wi.IngestionRequest.from_mapping({})
    assert req.latitude == 44.804 and req.start_date == "2025-06-01"


@pytest.mark.parametrize(
    "values",
    [
        {"latitude": 95},
        {"longitude": -200},
        {"start_date": "2025-13-01"},
        {"start_date": "2025-08-31", "end_date": "2025-06-01"},
        {"latitude": "north"},
    ],
)
def test_invalid_input_is_rejected(values):
    with pytest.raises(wi.IngestionError):
        wi.IngestionRequest.from_mapping(values)


def test_each_request_gets_its_own_s3_key():
    a = wi.IngestionRequest.from_mapping({"start_date": "2025-06-01", "end_date": "2025-06-30"})
    b = wi.IngestionRequest.from_mapping({"start_date": "2025-07-01", "end_date": "2025-07-31"})
    assert a.s3_key() != b.s3_key()
    assert a.s3_key() == "raw/latitude=44.804/longitude=20.4651/2025-06-01_2025-06-30.json"


def test_successful_run_writes_raw_json_unchanged(s3):
    session = FakeSession(FakeResponse(SAMPLE))
    result = wi.run_ingestion({}, BUCKET, s3, session=session)

    body = s3.get_object(Bucket=BUCKET, Key=result["key"])["Body"].read()
    assert json.loads(body) == SAMPLE
    assert result["hours"] == 2
    assert session.calls[0]["timeout"] == wi.REQUEST_TIMEOUT_SECONDS


@pytest.mark.parametrize(
    "session",
    [
        FakeSession(exc=requests.ConnectionError("down")),
        FakeSession(FakeResponse(status=503)),
        FakeSession(FakeResponse(bad_json=True)),
        FakeSession(FakeResponse({"hourly": {"time": []}})),
    ],
)
def test_api_failures_raise_and_write_nothing(s3, session):
    with pytest.raises(wi.WeatherApiError):
        wi.run_ingestion({}, BUCKET, s3, session=session)
    assert s3.list_objects_v2(Bucket=BUCKET).get("KeyCount", 0) == 0


def test_missing_bucket_name_raises(s3):
    with pytest.raises(wi.IngestionError):
        wi.run_ingestion({}, "", s3, session=FakeSession(FakeResponse(SAMPLE)))


def test_lambda_handler_raises_instead_of_returning_500(s3, monkeypatch):
    monkeypatch.setenv("S3_BUCKET_NAME", BUCKET)
    import lambda_function

    monkeypatch.setattr(lambda_function, "s3", s3)
    monkeypatch.setattr(
        wi.requests, "get", lambda *a, **k: (_ for _ in ()).throw(requests.ConnectionError("down"))
    )
    with pytest.raises(wi.WeatherApiError):
        lambda_function.lambda_handler({}, None)


def test_ecs_app_reads_env_and_exits_nonzero_on_failure(s3, monkeypatch):
    import ecs_app

    monkeypatch.setenv("S3_BUCKET_NAME", BUCKET)
    monkeypatch.setenv("START_DATE", "2025-07-01")
    monkeypatch.setenv("END_DATE", "2025-07-02")
    monkeypatch.setattr(ecs_app.boto3, "client", lambda *a, **k: s3)

    captured = {}

    def fake_get(url, params=None, timeout=None):
        captured.update(params)
        return FakeResponse(SAMPLE)

    monkeypatch.setattr(wi.requests, "get", fake_get)
    assert ecs_app.main() == 0
    assert captured["start_date"] == "2025-07-01"  # env vars reach the API call

    monkeypatch.setenv("START_DATE", "not-a-date")
    assert ecs_app.main() == 1
