# 🌦️ Mini Analytical Platform on AWS — Weather Edition

An end-to-end, serverless **data engineering pipeline on AWS** that ingests historical weather data from a public API, transforms it with **PySpark on AWS Glue**, stores it in a **data lake (S3 + Apache Iceberg)**, loads aggregates into **Aurora PostgreSQL**, and visualizes the results in **Amazon QuickSight** — all orchestrated with **AWS Step Functions**.

> Built as a hands-on pet project to practice the core skills of a data engineer: ingestion, data lake layering, Spark transformations, table formats, cataloging, orchestration, IAM, and BI.

![AWS](https://img.shields.io/badge/AWS-232F3E?logo=amazonwebservices&logoColor=white)
![Python](https://img.shields.io/badge/Python_3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Apache Iceberg](https://img.shields.io/badge/Apache_Iceberg-4E8EE9)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/Aurora_PostgreSQL-4169E1?logo=postgresql&logoColor=white)

---



## 📌 Table of Contents

- [Project Overview](#-project-overview)
- [Architecture](#%EF%B8%8F-architecture)
- [Tech Stack](#-tech-stack)
- [Pipeline Walkthrough](#pipeline-walkthrough)
- [Orchestration](#%EF%B8%8F-orchestration-with-step-functions)
- [Results: Athena & QuickSight](#-results)
- [Security & IAM](#-security--iam)
- [Repository Structure](#-repository-structure)
- [How to Reproduce](#-how-to-reproduce)
- [What I Learned](#-what-i-learned)
- [Roadmap](#%EF%B8%8F-roadmap--possible-improvements)

---



## 🎯 Project Overview


|                 |                                                                                                                                                  |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| **Data source** | [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)                                                       |
| **Location**    | Belgrade, Serbia (lat `44.804`, lon `20.4651`) — configurable via event input                                                                    |
| **Metrics**     | Hourly temperature, relative humidity, rain, snowfall, snow depth, surface pressure, wind speed                                                  |
| **Goal**        | Turn raw nested JSON into analytics-ready daily weather summaries, queryable in Athena, stored in a relational DB, and visualized in a dashboard |


**Key features**

- ✅ **Two interchangeable ingestion options** — serverless **AWS Lambda** *or* a **Dockerized Python app on ECS Fargate**
- ✅ **Medallion-style data lake** on S3: `raw/` (JSON) → `curated/` (Parquet) → `iceberg/` (aggregated Iceberg table)
- ✅ **3 PySpark Glue jobs**: cleaning & flattening, aggregation into Apache Iceberg, loading to Aurora PostgreSQL
- ✅ **Data quality handling** — missing values imputed with a moving-average window function
- ✅ **Glue Crawler + Data Catalog** for schema discovery; **Athena** for ad-hoc SQL
- ✅ **End-to-end orchestration** with Step Functions, including retries and parallel branches
- ✅ **QuickSight dashboard** on top of the aggregated data
- ✅ **Least-privilege IAM roles** documented per service

---



## 🏗️ Architecture

```mermaid
flowchart LR
    API[🌐 Open-Meteo API]

    subgraph Ingestion["Ingestion (choose one)"]
        L[λ AWS Lambda]
        E[🐳 ECS Fargate<br/>Docker container]
    end

    subgraph Lake["S3 Data Lake"]
        RAW[(raw/<br/>JSON)]
        CUR[(curated/<br/>Parquet, partitioned)]
        ICE[(iceberg/<br/>Iceberg table)]
    end

    G1[Glue Job #1<br/>Raw → Curated]
    CR[Glue Crawler]
    CAT[Glue Data Catalog]
    G2[Glue Job #2<br/>Aggregate → Iceberg]
    G3[Glue Job #3<br/>Load → Aurora]
    ATH[🔎 Amazon Athena]
    AUR[(Aurora PostgreSQL<br/>Serverless)]
    QS[📊 QuickSight]

    API --> L & E
    L & E --> RAW
    RAW --> G1 --> CUR
    CUR --> CR --> CAT
    CAT --> G2 --> ICE
    ICE --> ATH
    ICE --> G3 --> AUR --> QS

    SF{{⚙️ AWS Step Functions<br/>orchestrates the whole flow}}
    SF -.-> Ingestion
    SF -.-> G1
    SF -.-> CR
    SF -.-> G2
    SF -.-> G3
```



> 📎 The original diagram is available in [Architecture Diagram.pptx](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Architecture%20Diagram.pptx).

---



## 🧰 Tech Stack


| Layer             | Services / Tools                                                                                      |
| ----------------- | ----------------------------------------------------------------------------------------------------- |
| **Ingestion**     | AWS Lambda (+ Lambda Layers), Docker, Amazon ECR, Amazon ECS on Fargate, Python (`requests`, `boto3`) |
| **Storage**       | Amazon S3 (data lake), Apache Iceberg, Amazon Aurora PostgreSQL Serverless                            |
| **Processing**    | AWS Glue (PySpark), Spark JDBC connector                                                              |
| **Metadata**      | AWS Glue Crawler, AWS Glue Data Catalog                                                               |
| **Querying**      | Amazon Athena                                                                                         |
| **Orchestration** | AWS Step Functions (JSONata)                                                                          |
| **Visualization** | Amazon QuickSight                                                                                     |
| **Security**      | AWS IAM (service roles & policies)                                                                    |


---



## Pipeline Walkthrough



### I. Ingestion — API → S3 `raw/`

The ingestion script calls the Open-Meteo Archive API for a given location and date range and lands the **raw JSON response unchanged** in `s3://<bucket>/raw/data.json`. Parameters (`latitude`, `longitude`, `start_date`, `end_date`) are passed in the event payload, with sensible defaults.

The same code can be deployed in two ways, which lets me compare both approaches:


|                | **Option 1 — AWS Lambda**                                                                  | **Option 2 — ECS Fargate (Docker)**                                                  |
| -------------- | ------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------ |
| Code           | [Ingestion Option#1 - Lambda API Call](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Ingestion%20Option%231%20-%20Lambda%20API%20Call) | [Docker/](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/tree/main/Docker) · [Ingestion Option#2 - ECS](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Ingestion%20Option%232%20-%20ECS) |
| Packaging      | Lambda Layers (`requests`, `numpy`)                                                        | `python:3.11-slim` image pushed to **ECR**                                           |
| Best for       | Short, lightweight API calls                                                               | Long-running jobs, no 15-min limit, custom runtimes                                  |
| Failure signal | Returns `statusCode`                                                                       | Exits with code `1` so Step Functions marks the task as failed                       |




### II. Glue Job #1 — Raw → Curated

📄 [Glue Job#1 - Raw to Curated](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Glue%20Job%231%20-%20Raw%20to%20Curated)

Turns one deeply nested JSON document into a clean, tabular, columnar dataset:

- **Drops** unneeded metadata columns (elevation, generation time, timezone info…)
- **Flattens** the nested `hourly_units` struct
- **Explodes** parallel hourly arrays into one row per hour using `arrays_zip` + `explode`
- **Casts** ISO time strings to proper `timestamp` type and derives a `day` column
- **Imputes missing values** with a moving average over a ±5-hour window (`Window.rowsBetween(-5, 5)`)
- **Renames** columns to clean business names (`temperature`, `humidity`, `wind_speed`…)
- **Writes Snappy-compressed Parquet**, partitioned by `day`, to `s3://<bucket>/curated/` (purging the previous output for idempotent re-runs)

### III. Glue Crawler → Data Catalog

A Glue Crawler scans `curated/` and registers the table schema in the **Glue Data Catalog**, making it available to Glue jobs and Athena.

### IV. Glue Job #2 — Aggregate & store in Apache Iceberg

📄 [Glue Job#2 - Aggregate & store_Iceberg](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Glue%20Job%232%20-%20Aggregate%20%26%20store_Iceberg)

- Reads the curated table from the Data Catalog
- Computes **daily** `avg` **/** `min` **/** `max` for all 7 weather metrics (21 aggregate columns)
- Writes the result to an **Apache Iceberg** table `weather_daily_summary`, registered in the Glue Catalog — giving ACID transactions, schema evolution, and time travel on S3



### V. Glue Job #3 — Load into Aurora PostgreSQL

📄 [Glue Job#3 - Upsert to Aurora](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Glue%20Job%233%20-%20Upsert%20to%20Aurora)

- Reads the Iceberg table with Spark SQL
- Fetches connection details from a **Glue JDBC Connection**
- Writes the daily summary to **Aurora PostgreSQL Serverless** via the Spark JDBC connector (PostgreSQL driver + AWS Advanced JDBC Wrapper stored in S3)



### VI. Consumption — Athena & QuickSight

- **Athena** queries the Iceberg table directly on S3 for ad-hoc analysis
- **QuickSight** builds an interactive dashboard on the aggregated weather data

---



## ⚙️ Orchestration with Step Functions

The whole pipeline runs as a single **Step Functions state machine**. Two definitions are provided — one per ingestion option:

- [Step Functions Definition - Lambda data ingestion as a pipeline start](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Step%20Functions%20Definition%20-%20Lambda%20data%20ingestion%20as%20a%20pipeline%20start)
- [Step Functions Definition - ECS as a pipeline start](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Step%20Functions%20Definition%20-%20ECS%20as%20a%20pipeline%20start)

```mermaid
flowchart TD
    S([Start]) --> I["Ingestion<br/>Lambda Invoke  <i>or</i>  ECS RunTask (.sync)"]
    I --> J1["Glue: RawToCurated (.sync)"]
    J1 --> P{{Parallel}}
    P --> C["Glue: StartCrawler<br/>(refresh Data Catalog)"]
    P --> J2["Glue: Aggregate & store_Iceberg (.sync)"]
    J2 --> J3["Glue: UpsertToAurora"]
    C --> E([End])
    J3 --> E
```



**Design highlights**

- `.sync` **integrations** — the state machine waits for each Glue job / ECS task to finish before moving on
- **Retry with exponential backoff + jitter** on transient Lambda errors (3 attempts, backoff rate 2)
- **Parallel branch** — the crawler refresh and the aggregation → load chain run concurrently to shorten total runtime
- **ECS task in a private subnet** (`AssignPublicIp: DISABLED`) on Fargate
- Uses the modern **JSONata** query language for state input/output

---



## 📊 Results



### Amazon Athena — ad-hoc SQL on the Iceberg table

```sql
SELECT MAX(max_temperature) AS max_monthly_temp,
       MIN(min_temperature) AS min_monthly_temp
FROM   wheather_data.weather_daily_summary;
```


| Query                         | Screenshot                                                                                      |
| ----------------------------- | ----------------------------------------------------------------------------------------------- |
| Monthly min / max temperature | [Athena Query_MinMax temp.png](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Athena%20Queries/Athena%20Query_MinMax%20temp.png)             |
| Rain and snow days            | [Athena Query_RainAndSnowDays.png](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Athena%20Queries/Athena%20Query_RainAndSnowDays.png)       |
| Day with maximum snowfall     | [Athena Query_DayWithMaxShowFall.png](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/Athena%20Queries/Athena%20Query_DayWithMaxShowFall.png) |


![Athena query example](https://raw.githubusercontent.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/main/Athena%20Queries/Athena%20Query_MinMax%20temp.png)

### Amazon QuickSight — "Analysis of Summer Months Weather in Belgrade, 2025"

The dashboard ([QuickSight Dashboard.pdf](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/QuickSight%20Dashboard.pdf)) includes:

- **Line chart** — daily max vs. min temperature in August (peak **37.4 °C**)
- **Bar chart** — average relative humidity by month (June / July / August)
- **KPI tiles** — average rain (mm), wind speed (m/s), surface pressure (hPa)
- **Heatmap** — average daily temperature across the summer months

---



## 🔐 Security & IAM

Each service runs under its **own dedicated IAM role** following the principle of least privilege. Full policy JSON is documented in [iam_roles.md](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/iam_roles.md).


| Role                    | Used by       | Purpose                                                                  |
| ----------------------- | ------------- | ------------------------------------------------------------------------ |
| Lambda execution role   | AWS Lambda    | Call the API, write to S3, CloudWatch logs                               |
| ECS task execution role | ECS Fargate   | Pull image from ECR, write to S3, logs                                   |
| Glue role               | Glue jobs     | Read/write S3, Data Catalog, JDBC connection                             |
| Glue Crawler role       | Glue Crawler  | Scan the curated S3 prefix                                               |
| Step Functions role     | State machine | Invoke Lambda, run ECS tasks, start Glue jobs & crawler (`iam:PassRole`) |


---



## 📁 Repository Structure

```
.
├── Architecture Diagram.pptx                        # Original architecture diagram
├── Ingestion Option#1 - Lambda API Call             # Lambda ingestion code
├── Ingestion Option#2 - ECS                         # ECS ingestion code
├── Docker/
│   ├── Dockerfile                                   # python:3.11-slim image
│   ├── app.py                                       # Containerized ingestion app
│   └── requirements.txt
├── Glue Job#1 - Raw to Curated                      # PySpark: flatten, clean, impute → Parquet
├── Glue Job#2 - Aggregate & store_Iceberg           # PySpark: daily aggregates → Iceberg
├── Glue Job#3 - Upsert to Aurora                    # PySpark: Iceberg → Aurora PostgreSQL (JDBC)
├── Step Functions Definition - Lambda ...           # State machine (Lambda start)
├── Step Functions Definition - ECS ...              # State machine (ECS start)
├── Athena Queries/                                  # Query result screenshots
├── QuickSight Dashboard.pdf                         # Dashboard export
├── iam_roles.md                                     # IAM roles & policies
└── README.md
```

---



## 🚀 How to Reproduce

<details>
<summary><b>Click to expand setup steps</b></summary>


1. **S3** — create a general-purpose bucket (e.g. `your-bucket-name`) with prefixes `raw/`, `curated/`, `iceberg/`, `JDBC/`.
2. **Ingestion**
  - *Lambda:* create a Lambda Layer with `requests` and `numpy`, deploy the Lambda code, and set the env var `S3_BUCKET_NAME`.
  - *ECS:* build the image from `Docker/`, push it to **ECR**, create an ECS Fargate cluster and a task definition with `S3_BUCKET_NAME`.
3. **Glue Data Catalog** — create a database and a **Glue Crawler** pointing at `s3://<bucket>/curated/`.
4. **Aurora** — create an **Aurora PostgreSQL Serverless** cluster (enables the RDS Query Editor) with a `weather` database.
5. **JDBC connector**
  - Upload `aws-advanced-jdbc-wrapper-*.jar` and `postgresql-*.jar` to `s3://<bucket>/JDBC/`
  - Create a **Glue JDBC Connection** with the connection URL and driver path.
6. **Glue jobs** — create the 3 jobs from the scripts in this repo (job names: `RawToCurated`, `Aggregate & store_Iceberg`, `UpsertToAurora`); enable Iceberg support (`--datalake-formats iceberg`) for jobs 2 and 3, and pass `--CONNECTION_NAME` to job 3.
7. **IAM** — create the roles described in [iam_roles.md](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/blob/main/iam_roles.md).
8. **Step Functions** — create a state machine from one of the two definitions, replacing ARNs, subnet and security group IDs with your own.
9. **Run** the state machine, e.g. with input:
  ```json
   { "latitude": 44.804, "longitude": 20.4651, "start_date": "2025-06-01", "end_date": "2025-08-31" }
  ```
10. **Explore** results in Athena and build a QuickSight dataset on top of Aurora / Athena.

</details>



---



## 💡 What I Learned

- Designing a **layered data lake** (raw → curated → aggregated) and why each layer exists
- Working with **nested JSON in Spark** — `arrays_zip`, `explode`, struct flattening
- Handling **missing data** with **window functions** instead of dropping rows
- The benefits of **columnar formats** (Parquet + Snappy) and **partitioning** for query cost and speed
- How **Apache Iceberg** brings table semantics (ACID, schema evolution, time travel) to S3
- Connecting Glue/Spark to a **relational database via JDBC**, including custom drivers
- Trade-offs between **Lambda vs. containers on Fargate** for ingestion workloads
- Building **resilient orchestration** with Step Functions: sync integrations, retries, parallel branches
- Configuring **IAM roles** per service and passing roles between services

---



## 🗺️ Roadmap / Possible Improvements

- [ ] Move database credentials to **AWS Secrets Manager** and read them in the Glue job
- [ ] Replace hardcoded bucket names / ARNs with **job parameters** and environment config
- [ ] Implement a true **upsert** (`INSERT … ON CONFLICT` / Iceberg `MERGE INTO`) instead of overwrite
- [ ] Use **date-based S3 keys** (`raw/yyyy/mm/dd/…`) and partition by full date for **incremental loads** across months
- [ ] Add **data quality checks** (AWS Glue Data Quality / Great Expectations)
- [ ] Schedule runs with **Amazon EventBridge** and add failure alerts via **SNS**
- [ ] Provision all infrastructure as code with **Terraform / AWS CDK**
- [ ] Add **CI/CD** (GitHub Actions) for linting, unit tests, and deploying Glue scripts & Docker image
- [ ] Support **multiple cities** in a single run

---



## 👩‍💻 Author

**Yulia Nikitina** — aspiring Data Engineer
🔗 [GitHub](https://github.com/julianikitina-14) · 💼 LinkedIn: *add your link here*

⭐ If you find this project useful, feel free to star the repo!