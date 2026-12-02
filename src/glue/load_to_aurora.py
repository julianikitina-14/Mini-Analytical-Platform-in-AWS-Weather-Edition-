import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import SparkSession

# Getting connection name 
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'CONNECTION_NAME'])

# Iceberg table name
ICEBERG_TABLE = "glue_catalog.wheather_data.weather_daily_summary"
# PostgreSQL table name
POSTGRES_TABLE = "weather_daily_summary"
PRIMARY_KEY_COLUMN = "day" # Primary Key column

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

#spark.conf.set("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtension")
#spark.conf.set("spark.sql.defaultCatalog", "glue_catalog") 
spark.conf.set("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
spark.conf.set("spark.sql.catalog.glue_catalog.warehouse", "s3://yn-wheather-analytics-2025/iceberg/")
spark.conf.set("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
spark.conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")

# 1. Reading data from Apache Iceberg Table 
print(f"Reading data from Iceberg table: {ICEBERG_TABLE}")


df = spark.sql(f"SELECT * FROM {ICEBERG_TABLE}")

# --- 2.  JDBC for Upsert ---

#  Getitng conenction options from Glue connection

import boto3

# Get connection details from Glue Data Catalog
glue_client = boto3.client('glue')
connection_response = glue_client.get_connection(Name=args['CONNECTION_NAME'])
connection_properties = connection_response['Connection']['ConnectionProperties']

# Extract JDBC connection details
jdbc_url = connection_properties['JDBC_CONNECTION_URL']
jdbc_user = '<REMOVED>' # 'postgres'
jdbc_password = '<REMOVED>' #'<REMOVED>'

#jdbc_url = glueContext.extract_jdbc_url(args['CONNECTION_NAME'])
#jdbc_user = glueContext.extract_jdbc_user(args['CONNECTION_NAME'])
#jdbc_password = glueContext.extract_jdbc_password(args['CONNECTION_NAME'])

# --- 3. Upsert to PostgreSQL ---

jdbc_write_options = {
    "url":"jdbc:postgresql://<AURORA_ENDPOINT>:5432/weather", #initial - "jdbc:postgresql://<AURORA_ENDPOINT>:5432/weather", ver 2 - "jdbc:postgresql://<AURORA_ENDPOINT>:5432/weather"
    "user": jdbc_user,
    "password": jdbc_password,
    "dbtable": POSTGRES_TABLE,
    "driver": "org.postgresql.Driver",
    "connectTimeout": "90", # <- for Serverless
    "queryTimeout": "3600",
    "currentSchema": "public"
}

print(f"Writing {df.count()} records to PostgreSQL table: {POSTGRES_TABLE}")

df.write.format("jdbc").options(**jdbc_write_options).mode("overwrite").save()

job.commit() 
print("Job finished successfully! Data loaded into Aurora PostgreSQL.")
