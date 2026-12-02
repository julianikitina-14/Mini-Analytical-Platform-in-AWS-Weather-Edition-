"""Glue job 2 - Curated (Parquet) -> daily summary in an Apache Iceberg table.

Job parameters:
    --BUCKET            S3 bucket of the data lake
    --DATABASE          Glue Data Catalog database (e.g. weather_data)
    --datalake-formats  iceberg
    --extra-py-files    s3://<bucket>/code/weather_transforms.py

Reads the curated Parquet files straight from S3 rather than through the
crawler-maintained catalog table, so it does not depend on the crawler having
finished (the crawler runs in parallel and only serves Athena).
"""

import sys

import weather_transforms as wt
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "DATABASE"])
bucket, database = args["BUCKET"], args["DATABASE"]

glue_context = GlueContext(SparkContext.getOrCreate())
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

catalog = "glue_catalog"
spark.conf.set(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")
spark.conf.set(f"spark.sql.catalog.{catalog}.warehouse", f"s3://{bucket}/iceberg/")
spark.conf.set(f"spark.sql.catalog.{catalog}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
spark.conf.set(f"spark.sql.catalog.{catalog}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")

curated = spark.read.parquet(f"s3://{bucket}/curated/")
daily = wt.aggregate_daily(curated).select(*wt.daily_columns())

table = f"{catalog}.{database}.weather_daily_summary"
print(f"Writing {daily.count()} daily rows to {table}")
(
    daily.writeTo(table)
    .using("iceberg")
    .tableProperty("write.parquet.compression-codec", "snappy")
    .partitionedBy(daily["date"])
    .createOrReplace()
)

job.commit()
