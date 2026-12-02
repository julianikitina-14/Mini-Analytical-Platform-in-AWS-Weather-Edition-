"""Glue job 3 - Iceberg daily summary -> Aurora PostgreSQL (upsert).

Job parameters:
    --BUCKET            S3 bucket of the data lake (Iceberg warehouse)
    --DATABASE          Glue Data Catalog database holding the Iceberg table
    --CONNECTION_NAME   Glue JDBC connection to Aurora (holds URL + credentials,
                        ideally backed by a Secrets Manager secret)
    --datalake-formats  iceberg
    --extra-py-files    s3://<bucket>/code/weather_transforms.py

No credentials live in this code: URL, user and password come from the Glue
connection at run time.

Upsert in two steps, because Spark's JDBC writer can only append or overwrite:
  1. write the daily summary to a staging table (overwritten each run);
  2. run INSERT ... ON CONFLICT (latitude, longitude, date) DO UPDATE into the
     target table, which has a primary key and survives every run.
Re-running the job therefore updates existing days instead of duplicating or
dropping them.
"""

import sys

import weather_transforms as wt
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "DATABASE", "CONNECTION_NAME"])

TARGET_TABLE = "public.weather_daily_summary"
STAGING_TABLE = "public.weather_daily_summary_staging"

glue_context = GlueContext(SparkContext.getOrCreate())
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

catalog = "glue_catalog"
spark.conf.set(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")
spark.conf.set(f"spark.sql.catalog.{catalog}.warehouse", f"s3://{args['BUCKET']}/iceberg/")
spark.conf.set(f"spark.sql.catalog.{catalog}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
spark.conf.set(f"spark.sql.catalog.{catalog}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")

daily = spark.table(f"{catalog}.{args['DATABASE']}.weather_daily_summary").select(*wt.daily_columns())

# Connection details (URL, user, password) from the Glue connection - never hardcoded
jdbc = glue_context.extract_jdbc_conf(args["CONNECTION_NAME"])
jdbc_url = jdbc.get("fullUrl") or jdbc["url"]

# 1. Staging table
print(f"Writing {daily.count()} rows to {STAGING_TABLE}")
(
    daily.write.format("jdbc")
    .option("url", jdbc_url)
    .option("user", jdbc["user"])
    .option("password", jdbc["password"])
    .option("driver", "org.postgresql.Driver")
    .option("dbtable", STAGING_TABLE)
    .option("truncate", "true")
    .mode("overwrite")
    .save()
)

# 2. Upsert into the target table, in one transaction
jvm = spark.sparkContext._jvm
connection = jvm.java.sql.DriverManager.getConnection(jdbc_url, jdbc["user"], jdbc["password"])
try:
    connection.setAutoCommit(False)
    statement = connection.createStatement()
    statement.execute(wt.create_table_sql(TARGET_TABLE))
    affected = statement.executeUpdate(wt.upsert_sql(TARGET_TABLE, STAGING_TABLE))
    connection.commit()
    print(f"Upserted {affected} rows into {TARGET_TABLE}")
except Exception:
    connection.rollback()
    raise
finally:
    connection.close()

job.commit()
