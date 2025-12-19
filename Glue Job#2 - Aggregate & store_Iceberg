import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

#add needed configurations
spark.conf.set("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
spark.conf.set("spark.sql.catalog.glue_catalog.warehouse", "s3://yn-wheather-analytics-2025/iceberg/")
spark.conf.set("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
spark.conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")


# 2. Read data (Curated Parquet)
# Table from Glue Catalog 

from pyspark.sql.functions import col, avg, min, max, count
source_table_name = "wheather_tablecurated" 
source_database = "wheather_data" 

datasource0 = glueContext.create_dynamic_frame.from_catalog(
    database=source_database,
    table_name=source_table_name,
    transformation_ctx="datasource0"
)

df = datasource0.toDF()

# 3. Daily aggregations

aggregation_columns = ["temperature", "humidity", "rain", "snowfall", "snow_depth", "surface_pressure", "wind_speed"]
aggregation_expressions = []

for column in aggregation_columns:
    aggregation_expressions.extend([
        avg(col(column)).alias(f"avg_{column}"),
        min(col(column)).alias(f"min_{column}"),
        max(col(column)).alias(f"max_{column}")
    ])
df_agg = df.groupBy("day").agg(*aggregation_expressions)

# 4. Creation of Iceberg Table and writing into it

iceberg_table_name = "weather_daily_summary"
full_table_name = f"glue_catalog.{source_database}.{iceberg_table_name}"

df_agg.writeTo(full_table_name) \
    .using("iceberg") \
    .option("table-type", "ICEBERG") \
    .option("format", "parquet") \
    .option("write.parquet.compression-codec", "snappy") \
    .createOrReplace() 

job.commit()
