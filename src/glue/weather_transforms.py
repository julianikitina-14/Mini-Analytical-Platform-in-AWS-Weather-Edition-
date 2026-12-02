"""Pure PySpark transformations shared by the Glue jobs.

Nothing in here imports awsglue, so every function can be unit-tested on a
laptop with plain PySpark (see tests/test_transforms.py). The Glue jobs
receive this file through the `--extra-py-files` job parameter.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Open-Meteo hourly variable -> clean business column name
METRICS = {
    "temperature_2m": "temperature",
    "relative_humidity_2m": "humidity",
    "rain": "rain",
    "snowfall": "snowfall",
    "snow_depth": "snow_depth",
    "surface_pressure": "surface_pressure",
    "wind_speed_10m": "wind_speed",
}
KEY_COLUMNS = ["latitude", "longitude", "timestamp"]
DAILY_KEY = ["latitude", "longitude", "date"]

# Missing hourly values are filled with the average of the 5 hours before and after.
IMPUTE_WINDOW_HOURS = 5

# Plausibility limits for the data-quality check: (min, max), None = unbounded
VALID_RANGES = {
    "temperature": (-60.0, 60.0),
    "humidity": (0.0, 100.0),
    "rain": (0.0, None),
    "snowfall": (0.0, None),
    "snow_depth": (0.0, None),
    "surface_pressure": (850.0, 1100.0),
    "wind_speed": (0.0, 200.0),
}


def read_raw_json(spark, path: str) -> DataFrame:
    """Read every raw API response under `path`.

    recursiveFileLookup: the raw files sit under folders like
    `latitude=44.804/longitude=20.4651/`; without this option Spark would treat
    those folder names as partition columns that clash with the JSON fields.
    """
    return (
        spark.read.option("multiLine", True)
        .option("recursiveFileLookup", True)
        .json(path)
    )


def flatten_hourly(raw: DataFrame) -> DataFrame:
    """One nested API response per row -> one row per location and hour."""
    zipped = F.arrays_zip(
        F.col("hourly.time").alias("time"),
        *[F.col(f"hourly.{api}").alias(api) for api in METRICS],
    )
    exploded = raw.select("latitude", "longitude", F.explode(zipped).alias("h"))
    return exploded.select(
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        # The API returns local time of the location ("2025-06-01T13:00")
        F.to_timestamp(F.col("h.time"), "yyyy-MM-dd'T'HH:mm").alias("timestamp"),
        *[F.col(f"h.{api}").cast("double").alias(name) for api, name in METRICS.items()],
    )


def add_date(df: DataFrame) -> DataFrame:
    """Calendar date of each hour.

    The first version used dayofmonth(), which returns 1-31: with three months
    of data, 1 June, 1 July and 1 August all became "day 1" and were averaged
    together. A real date keeps them apart.
    """
    return df.withColumn("date", F.to_date("timestamp"))


def deduplicate(df: DataFrame) -> DataFrame:
    """Overlapping API requests can deliver the same hour twice; keep one."""
    return df.dropDuplicates(KEY_COLUMNS)


def impute_missing(df: DataFrame, hours: int = IMPUTE_WINDOW_HOURS) -> DataFrame:
    """Fill nulls with the moving average of the surrounding +-`hours` rows.

    The window is partitioned by location, so one city's values never fill
    another city's gaps (and Spark does not have to pull all rows into one
    partition, which a window without partitionBy forces).

    The window is measured in time (+-`hours` hours), not in rows: with a
    row-based window, a gap in the data (e.g. one request for June and one for
    July) would let a missing June hour be filled with July values.
    """
    seconds = hours * 3600
    window = (
        Window.partitionBy("latitude", "longitude")
        .orderBy(F.col("timestamp").cast("long"))
        .rangeBetween(-seconds, seconds)
    )
    for name in METRICS.values():
        df = df.withColumn(name, F.coalesce(F.col(name), F.avg(F.col(name)).over(window)))
    return df


def curate(raw: DataFrame) -> DataFrame:
    """Full raw -> curated transformation used by Glue job 1."""
    return impute_missing(deduplicate(add_date(flatten_hourly(raw))))


def data_quality_issues(df: DataFrame) -> list[str]:
    """Return a list of problems; an empty list means the data passed.

    Checks: data present, no duplicate hours, no nulls left after imputation,
    values within physically plausible ranges.
    """
    issues: list[str] = []
    total = df.count()
    if total == 0:
        return ["no rows"]

    duplicates = total - df.dropDuplicates(KEY_COLUMNS).count()
    if duplicates:
        issues.append(f"{duplicates} duplicate (latitude, longitude, timestamp) rows")

    checks = []
    for name in METRICS.values():
        checks.append(F.sum(F.col(name).isNull().cast("int")).alias(f"{name}__nulls"))
        low, high = VALID_RANGES[name]
        out_of_range = F.lit(False)
        if low is not None:
            out_of_range = out_of_range | (F.col(name) < low)
        if high is not None:
            out_of_range = out_of_range | (F.col(name) > high)
        checks.append(F.sum(out_of_range.cast("int")).alias(f"{name}__out_of_range"))
    checks.append(F.sum(F.col("timestamp").isNull().cast("int")).alias("timestamp__nulls"))

    row = df.agg(*checks).first().asDict()
    for column, count in row.items():
        if count:
            name, problem = column.split("__")
            issues.append(f"{name}: {count} {problem.replace('_', ' ')} value(s)")
    return issues


def aggregate_daily(df: DataFrame) -> DataFrame:
    """Daily avg / min / max of every metric, per location and calendar date."""
    expressions = [F.count("*").alias("hours")]
    for name in METRICS.values():
        expressions += [
            F.avg(name).alias(f"avg_{name}"),
            F.min(name).alias(f"min_{name}"),
            F.max(name).alias(f"max_{name}"),
        ]
    return df.groupBy(*DAILY_KEY).agg(*expressions)


def daily_columns() -> list[str]:
    """Column order of the daily summary table (Iceberg and PostgreSQL)."""
    cols = [*DAILY_KEY, "hours"]
    for name in METRICS.values():
        cols += [f"avg_{name}", f"min_{name}", f"max_{name}"]
    return cols


# --------------------------------------------------------------- PostgreSQL SQL

def create_table_sql(table: str) -> str:
    metric_cols = ",\n    ".join(f"{c} double precision" for c in daily_columns()[4:])
    return (
        f"CREATE TABLE IF NOT EXISTS {table} (\n"
        f"    latitude double precision NOT NULL,\n"
        f"    longitude double precision NOT NULL,\n"
        f"    date date NOT NULL,\n"
        f"    hours integer NOT NULL,\n"
        f"    {metric_cols},\n"
        f"    loaded_at timestamptz NOT NULL DEFAULT now(),\n"
        f"    PRIMARY KEY (latitude, longitude, date)\n"
        f")"
    )


def upsert_sql(target: str, staging: str) -> str:
    """Insert new days, update days that already exist (idempotent re-runs)."""
    cols = daily_columns()
    col_list = ", ".join(cols)
    updates = ",\n    ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in DAILY_KEY)
    return (
        f"INSERT INTO {target} ({col_list})\n"
        f"SELECT {col_list} FROM {staging}\n"
        f"ON CONFLICT (latitude, longitude, date) DO UPDATE SET\n"
        f"    {updates},\n"
        f"    loaded_at = now()"
    )
