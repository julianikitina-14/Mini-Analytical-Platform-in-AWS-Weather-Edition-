import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, explode, struct, arrays_zip, from_json
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, DoubleType, LongType
from awsglue.dynamicframe import DynamicFrame
  
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
try:
    dyf = glueContext.create_dynamic_frame.from_options(
        connection_type='s3',
        connection_options={"paths": ['s3://yn-wheather-analytics-2025/raw/data.json']},
        format='json',
        format_options={"groupFiles": "true"}
    )
    print("Successfully loaded data. Initial row count:", dyf.count())
    print("Original Schema (DynamicFrame):")
except Exception as e:
    print(f"Error loading data: {e}")
    # Handle the error or exit gracefully
    # For a Glue job, you might want to log the error and stop the job
    raise e
# Convert the DynamicFrame to a DataFrame
df = dyf.toDF()

# Dropping the not needed columns
df_drop = df.drop(col("elevation"), col("generationtime_ms"), col("timezone"), col("timezone_abbreviation"), col("utc_offset_seconds"), col("hourly_units_time"))
# Unnesting the 'hourly_units' struct
# This part of the logic selects all top-level columns and flattens the
# 'hourly_units' struct by selecting its fields directly and giving them aliases.
unnested_df = df_drop.select(
    col("latitude"),
    col("longitude"),
    col("hourly_units.temperature_2m").alias("hourly_units_temperature_2m"),
    col("hourly_units.relative_humidity_2m").alias("hourly_units_relative_humidity_2m"),
    col("hourly_units.rain").alias("hourly_units_rain"),
    col("hourly_units.snowfall").alias("hourly_units_snowfall"),
    col("hourly_units.snow_depth").alias("hourly_units_snow_depth"),
    col("hourly_units.surface_pressure").alias("hourly_units_surface_pressure"),
    col("hourly_units.wind_speed_10m").alias("hourly_units_wind_speed_10m"),
    col("hourly") # Keep the 'hourly' struct for further unnesting
)

# Unnesting the 'hourly' arrays using arrays_zip and explode

unparsed_df = unnested_df.withColumn(
    "hourly_data",
    explode(
        arrays_zip(
            col("hourly.time"),
            col("hourly.temperature_2m"),
            col("hourly.relative_humidity_2m"),
            col("hourly.rain"),
            col("hourly.snowfall"),
            col("hourly.snow_depth"),
            col("hourly.surface_pressure"),
            col("hourly.wind_speed_10m")
        )
    )
).drop("hourly").select(
    col("latitude"),
    col("longitude"),
    col("hourly_units_temperature_2m"),
    col("hourly_units_relative_humidity_2m"),
    col("hourly_units_rain"),
    col("hourly_units_snowfall"),
    col("hourly_units_snow_depth"),
    col("hourly_units_surface_pressure"),
    col("hourly_units_wind_speed_10m"),
    col("hourly_data.time").alias("hourly_time"),
    col("hourly_data.temperature_2m").alias("hourly_temperature_2m"),
    col("hourly_data.relative_humidity_2m").alias("hourly_relative_humidity_2m"),
    col("hourly_data.rain").alias("hourly_rain"),
    col("hourly_data.snowfall").alias("hourly_snowfall"),
    col("hourly_data.snow_depth").alias("hourly_snow_depth"),
    col("hourly_data.surface_pressure").alias("hourly_surface_pressure"),
    col("hourly_data.wind_speed_10m").alias("hourly_wind_speed_10m")
)


#transforming time units from string to timestamp
from pyspark.sql import functions as F
input_format = "yyyy-MM-dd'T'HH:mm"

df_transformed = unparsed_df.withColumn("hourly_timestamp",
    F.to_timestamp(F.col("hourly_time"), input_format)
).drop(col("hourly_time"))

#adding a Day column
df_final = df_transformed.withColumn("day",F.dayofmonth(F.col("hourly_timestamp")))

# NULLS handling

from pyspark.sql import Window

# Window creation: sort by timestamp,  5 rows before and 5 rows after, needed for moving average calculation in terms of the Window

window_spec = Window.orderBy("hourly_timestamp").rowsBetween(-5, 5) 

# Columns to check and fill out with MEAN
columns_to_impute = [
    "hourly_temperature_2m", 
    "hourly_relative_humidity_2m", 
    "hourly_rain",
    "hourly_snowfall",
    "hourly_snow_depth",
    "hourly_surface_pressure",
    "hourly_wind_speed_10m"
]

# Creating list of expressions for Select
# Starting with the existing columns
select_expressions = [F.col("*")]

for col_name in columns_to_impute:
    # Interpolation logic:
    # If NULL, use moving average in terms of Window defined
    # Otherwise, keep existing value.
    interpolation_expression = F.when(
        F.col(col_name).isNull(),
        F.avg(F.col(col_name)).over(window_spec)
    ).otherwise(F.col(col_name)).alias(f"{col_name}_imputed") # Новое имя столбца
    
    # Adding expression to the list
    select_expressions.append(interpolation_expression)


df_interpolated = df_final.select(*select_expressions)

# Old columns should be deleted
cols_to_drop = columns_to_impute
df_final_clean = df_interpolated.drop(*cols_to_drop)

#renaming columns
df_ready = df_final_clean \
    .withColumnRenamed("hourly_temperature_2m_imputed", "temperature") \
    .withColumnRenamed("hourly_relative_humidity_2m_imputed", "humidity") \
    .withColumnRenamed("hourly_rain_imputed", "rain") \
    .withColumnRenamed("hourly_snowfall_imputed", "snowfall") \
    .withColumnRenamed("hourly_snow_depth_imputed", "snow_depth") \
    .withColumnRenamed("hourly_surface_pressure_imputed", "surface_pressure") \
    .withColumnRenamed("hourly_wind_speed_10m_imputed", "wind_speed") \
    .withColumnRenamed("hourly_timestamp", "timestamp")

# Convert the final DataFrame back to a DynamicFrame, which can then be used
# to write to a Glue Data Catalog table or other Glue data sinks.
final_dyf = DynamicFrame.fromDF(df_ready, glueContext, "final_dyf_conversion")

# Save curated parquet
S3_OUTPUT_PATH = "s3://yn-wheather-analytics-2025/curated/"

# Clean Up the S3 bucket (overwrite)
glueContext.purge_s3_path(
    S3_OUTPUT_PATH, 
    options={"retentionPeriod": 0} # retentionPeriod: 0 means instant deletion
)

glueContext.write_dynamic_frame.from_options(
    frame = final_dyf,
    connection_type = "s3",
    connection_options = {
        "path": S3_OUTPUT_PATH,
        "partitionKeys": ["day"]
    },
    format = "parquet",
    format_options = {
        "compression": "snappy"
    },
    transformation_ctx = "s3output"
)
job.commit()
