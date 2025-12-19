# Set Up Instructions


## 1. Upload Lambda Layers for Lambda function to execute data ingestion
   required packages: numpy, requests (package folder provided in this repository)
## 1.2 If using ECS task for data ingestion, use the "dockerimage_ingestion" file folder to push to ECR
## 2. Create a general purpose S3 bucket with "your-bucket-name" to store raw, curated data
## 3. Create a crawler for viewing curated data in the Glue Data Catalog
## 4. Create a database - Aurora engine with PostrgeSQL (Aurora Serverless for DB availability directly in the Query Editor)
      We use the Spark JDBC connector, required prerequisites:
      - create an S3 folder "JDBC" and place there 2 wrappers: aws-advanced-jdbc-wrapper-***.jar and postgresql-***.jar
      - create a JDBC connector in Glue - set up connection URL, Driver Path (the file folder we created in the previous step)
