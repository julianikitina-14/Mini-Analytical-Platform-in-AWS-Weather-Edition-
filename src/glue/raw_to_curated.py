"""Glue job 1 - Raw (JSON) -> Curated (Parquet, partitioned by date).

Job parameters:
    --BUCKET           S3 bucket of the data lake (e.g. my-weather-bucket)
    --extra-py-files   s3://<bucket>/code/weather_transforms.py

Reads every raw API response under s3://<bucket>/raw/, flattens it to one row
per location and hour, removes duplicate hours, fills gaps, runs the data
quality checks and rewrites s3://<bucket>/curated/ (full rebuild - idempotent).
The job FAILS if the data-quality checks find a problem, so bad data never
reaches the aggregate layer.
"""

import sys

import weather_transforms as wt
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
raw_path = f"s3://{args['BUCKET']}/raw/"
curated_path = f"s3://{args['BUCKET']}/curated/"

glue_context = GlueContext(SparkContext.getOrCreate())
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

raw = wt.read_raw_json(spark, raw_path)
curated = wt.curate(raw).cache()

issues = wt.data_quality_issues(curated)
if issues:
    raise RuntimeError("Data quality check failed: " + "; ".join(issues))

print(f"Writing {curated.count()} hourly rows to {curated_path}")
(
    curated.write.mode("overwrite")
    .partitionBy("date")
    .option("compression", "snappy")
    .parquet(curated_path)
)

job.commit()
