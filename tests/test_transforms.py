"""Tests for the Glue transformations, run on a local Spark session."""

import datetime as dt
import os

import pytest
from conftest import FIXTURES

wt = pytest.importorskip("weather_transforms")


@pytest.fixture(scope="module")
def raw(spark):
    return wt.read_raw_json(spark, str(FIXTURES / "raw"))


@pytest.fixture(scope="module")
def curated(raw):
    return wt.curate(raw).cache()


def test_reads_every_raw_file_without_partition_column_clash(raw):
    # two files under latitude=.../longitude=... folders, read as plain JSON
    assert raw.count() == 2


def test_flatten_gives_one_row_per_hour(raw):
    flat = wt.flatten_hourly(raw)
    assert flat.count() == 9  # 8 hours in file 1 + 1 overlapping hour in file 2
    assert set(flat.columns) == {"latitude", "longitude", "timestamp", *wt.METRICS.values()}


def test_duplicate_hours_are_removed(curated):
    assert curated.count() == 8


def test_date_keeps_same_day_of_month_apart(curated):
    """Regression: dayofmonth() merged 1 June and 1 July into one 'day 1'."""
    dates = sorted(r["date"] for r in curated.select("date").distinct().collect())
    assert dates == [dt.date(2025, 6, 1), dt.date(2025, 7, 1)]


def test_missing_values_are_imputed(curated):
    row = curated.filter("timestamp = '2025-06-01 01:00:00'").first()
    # hours within +-5h on the same location: 20, 22, 24 (July is a month away) -> 22.0
    assert row["temperature"] == pytest.approx(22.0)


def test_curated_data_passes_quality_checks(curated):
    assert wt.data_quality_issues(curated) == []


def test_quality_check_catches_bad_data(spark, curated):
    from pyspark.sql import functions as F

    bad = curated.withColumn(
        "humidity", F.when(F.col("date") == dt.date(2025, 6, 1), F.lit(150.0)).otherwise(F.col("humidity"))
    ).withColumn("rain", F.lit(None).cast("double"))
    issues = wt.data_quality_issues(bad)
    assert any("humidity" in i and "out of range" in i for i in issues)
    assert any("rain" in i and "nulls" in i for i in issues)
    assert wt.data_quality_issues(curated.limit(0)) == ["no rows"]


def test_daily_aggregates_per_date(curated):
    daily = {r["date"]: r for r in wt.aggregate_daily(curated).collect()}
    assert len(daily) == 2
    june, july = daily[dt.date(2025, 6, 1)], daily[dt.date(2025, 7, 1)]
    assert june["hours"] == 4 and july["hours"] == 4
    assert june["avg_temperature"] == pytest.approx((20 + 22 + 22 + 24) / 4)
    assert july["max_temperature"] == 32.0 and july["min_temperature"] == 30.0


def test_daily_columns_match_aggregate(curated):
    assert sorted(wt.aggregate_daily(curated).columns) == sorted(wt.daily_columns())


def test_upsert_sql_shape():
    sql = wt.upsert_sql("public.t", "public.t_staging")
    assert "ON CONFLICT (latitude, longitude, date) DO UPDATE SET" in sql
    assert "avg_temperature = EXCLUDED.avg_temperature" in sql
    assert "latitude = EXCLUDED.latitude" not in sql  # key columns are not updated


@pytest.mark.skipif(not os.environ.get("POSTGRES_DSN"), reason="set POSTGRES_DSN to run against PostgreSQL")
def test_upsert_against_real_postgres(curated):
    """Runs the same SQL the Glue job runs, against a real PostgreSQL (CI service / Docker)."""
    psycopg = pytest.importorskip("psycopg")
    rows = [tuple(r[c] for c in wt.daily_columns()) for r in wt.aggregate_daily(curated).collect()]
    cols = wt.daily_columns()
    staging_ddl = wt.create_table_sql("weather_daily_summary_staging").replace(
        "    PRIMARY KEY (latitude, longitude, date)\n", ""
    ).replace("loaded_at timestamptz NOT NULL DEFAULT now(),", "loaded_at timestamptz DEFAULT now()")

    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        cur = conn.cursor()
        cur.execute("DROP TABLE IF EXISTS weather_daily_summary, weather_daily_summary_staging")
        cur.execute(staging_ddl)
        cur.execute(wt.create_table_sql("weather_daily_summary"))
        placeholders = ", ".join(["%s"] * len(cols))
        insert = f"INSERT INTO weather_daily_summary_staging ({', '.join(cols)}) VALUES ({placeholders})"
        cur.executemany(insert, rows)

        cur.execute(wt.upsert_sql("weather_daily_summary", "weather_daily_summary_staging"))
        cur.execute(wt.upsert_sql("weather_daily_summary", "weather_daily_summary_staging"))  # re-run
        cur.execute("SELECT count(*) FROM weather_daily_summary")
        assert cur.fetchone()[0] == 2  # second run updated, did not duplicate

        cur.execute("UPDATE weather_daily_summary_staging SET max_temperature = 99")
        cur.execute(wt.upsert_sql("weather_daily_summary", "weather_daily_summary_staging"))
        cur.execute("SELECT max(max_temperature) FROM weather_daily_summary")
        assert cur.fetchone()[0] == 99  # existing days are updated
