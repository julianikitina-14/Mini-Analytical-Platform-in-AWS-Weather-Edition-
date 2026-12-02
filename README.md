# 🌦️ Mini Analytical Platform on AWS - Weather Edition

[![CI](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/actions/workflows/ci.yml/badge.svg)](https://github.com/julianikitina-14/Mini-Analytical-Platform-in-AWS-Weather-Edition-/actions/workflows/ci.yml)

An end-to-end, serverless **data engineering pipeline on AWS** that ingests historical weather data from a public API, transforms it with **PySpark on AWS Glue**, stores it in a **data lake (S3 + Apache Iceberg)**, loads aggregates into **Aurora PostgreSQL**, and visualizes the results in **Amazon QuickSight** — all orchestrated with **AWS Step Functions**.

> Built as a hands-on pet project to practice the core skills of a data engineer: ingestion, data lake layering, Spark transformations, table formats, cataloging, orchestration, IAM, and BI — then reviewed and refactored with tests, data-quality checks and CI.

![AWS](https://img.shields.io/badge/AWS-232F3E?logo=amazonwebservices&logoColor=white)
![Python](https://img.shields.io/badge/Python_3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Apache Iceberg](https://img.shields.io/badge/Apache_Iceberg-4E8EE9)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/Aurora_PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![pytest](https://img.shields.io/badge/tested_with-pytest-0A9EDC?logo=pytest&logoColor=white)

---

## 📌 Table of Contents

- [Project Overview](#-project-overview)
- [Project Status](#-project-status)
- [Architecture](#%EF%B8%8F-architecture)
- [Tech Stack](#-tech-stack)
- [Pipeline Walkthrough](#pipeline-walkthrough)
- [Orchestration](#%EF%B8%8F-orchestration-with-step-functions)
- [Data Quality](#-data-quality)
- [Testing & CI](#-testing--ci)
- [Results: Athena & QuickSight](#-results)
- [Security & IAM](#-security--iam)
- [Repository Structure](#-repository-structure)
- [How to Reproduce](#-how-to-reproduce)
- [Improvements After Review](#-improvements-after-review)
- [Known Limitations](#-known-limitations)
- [What I Learned](#-what-i-learned)

---

## 🎯 Project Overview

|                 |                                                                                                                                                  |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| **Data source** | [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)                                                       |
| **Location**    | Belgrade, Serbia (lat `44.804`, lon `20.4651`) — configurable per run                                                                            |
| **Metrics**     | Hourly temperature, relative humidity, rain, snowfall, snow depth, surface pressure, wind speed                                                  |
| **Goal**        | Turn raw nested JSON into analytics-ready daily weather summaries, queryable in Athena, stored in a relational DB, and visualized in a dashboard |

**Key features**

- **Two interchangeable ingestion options** — serverless **AWS Lambda** *or* a **Dockerized Python app on ECS Fargate**, sharing one ingestion module
- **Medallion-style data lake** on S3: `raw/` (JSON) → `curated/` (Parquet, partitioned by date) → `iceberg/` (daily summary table)
- **3 PySpark Glue jobs**: cleaning & flattening, aggregation into Apache Iceberg, upsert into Aurora PostgreSQL
- **Data-quality gate** — the pipeline stops if the curated data has duplicates, gaps or implausible values
- **Missing values imputed** with a moving-average window function, per location
- **Glue Crawler + Data Catalog** for schema discovery; **Athena** for ad-hoc SQL
- **End-to-end orchestration** with Step Functions, including retries and parallel branches
- **Unit tests run locally** (PySpark, moto, PostgreSQL) and on every push via **GitHub Actions**

---

## 🚦 Project Status

The pipeline ran end to end on AWS in 2025; the screenshots and the dashboard below are from that run.
**The AWS resources have since been torn down to avoid costs.**

The code was then reviewed and refactored (see [Improvements After Review](#-improvements-after-review)).
The refactored transformations, ingestion and upsert logic are verified by the automated tests in this
repository — locally and in CI — but the refactored version has **not been re-deployed to AWS**.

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
        RAW[(raw/<br/>JSON, one file per request)]
        CUR[(curated/<br/>Parquet, partitioned by date)]
        ICE[(iceberg/<br/>Iceberg table)]
    end

    G1[Glue Job #1<br/>Raw → Curated<br/>+ data-quality gate]
    CR[Glue Crawler]
    CAT[Glue Data Catalog]
    G2[Glue Job #2<br/>Aggregate → Iceberg]
    G3[Glue Job #3<br/>Upsert → Aurora]
    ATH[🔎 Amazon Athena]
    AUR[(Aurora PostgreSQL<br/>Serverless)]
    QS[📊 QuickSight]

    API --> L & E
    L & E --> RAW
    RAW --> G1 --> CUR
    CUR --> CR --> CAT --> ATH
    CUR --> G2 --> ICE
    ICE --> ATH
    ICE --> G3 --> AUR --> QS

    SF{{⚙️ AWS Step Functions<br/>orchestrates the whole flow}}
    SF -.-> Ingestion
    SF -.-> G1
    SF -.-> CR
    SF -.-> G2
    SF -.-> G3
```

> 📎 The original diagram is available in [docs/architecture_diagram.pptx](docs/architecture_diagram.pptx).

---

## 🧰 Tech Stack

| Layer             | Services / Tools                                                                         |
| ----------------- | ---------------------------------------------------------------------------------------- |
| **Ingestion**     | AWS Lambda (+ Lambda Layer), Docker, Amazon ECR, Amazon ECS on Fargate, Python (`requests`, `boto3`) |
| **Storage**       | Amazon S3 (data lake), Apache Iceberg, Amazon Aurora PostgreSQL Serverless               |
| **Processing**    | AWS Glue (PySpark), Spark JDBC                                                           |
| **Metadata**      | AWS Glue Crawler, AWS Glue Data Catalog                                                  |
| **Querying**      | Amazon Athena                                                                            |
| **Orchestration** | AWS Step Functions (JSONata)                                                             |
| **Visualization** | Amazon QuickSight                                                                        |
| **Security**      | AWS IAM (a dedicated role per service), Glue connection for database credentials         |
| **Quality**       | pytest, moto, local PySpark, PostgreSQL, ruff, GitHub Actions                            |

---

## Pipeline Walkthrough

### I. Ingestion — API → S3 `raw/`

📄 [src/ingestion/weather_ingest.py](src/ingestion/weather_ingest.py) (shared logic) ·
[lambda_function.py](src/ingestion/lambda_function.py) · [ecs_app.py](src/ingestion/ecs_app.py)

The ingestion code validates the parameters (`latitude`, `longitude`, `start_date`, `end_date`), calls the
Open-Meteo Archive API with a timeout, and lands the **raw JSON response unchanged** in S3 — one object per
request, e.g. `raw/latitude=44.804/longitude=20.4651/2025-06-01_2025-08-31.json`, so runs never overwrite
each other. Any failure **raises**, so Step Functions sees a failed task (and retries temporary API errors).

|                | **Option 1 — AWS Lambda**                                    | **Option 2 — ECS Fargate (Docker)**                                      |
| -------------- | ------------------------------------------------------------ | ------------------------------------------------------------------------ |
| Entry point    | `lambda_function.lambda_handler(event)`                      | `ecs_app.py` — parameters from environment variables                     |
| Packaging      | `weather_ingest.py` + handler in one zip, `requests` as a layer | [docker/Dockerfile](docker/Dockerfile) (`python:3.11-slim`, non-root) → **ECR** |
| Parameters     | Step Functions passes the state input as the event           | Step Functions passes them as `ContainerOverrides` env vars               |
| Best for       | Short, lightweight API calls                                 | Long-running jobs, no 15-min limit, custom runtimes                      |
| Failure signal | Raises an exception                                          | Exits with code `1`                                                      |

### II. Glue Job #1 — Raw → Curated

📄 [src/glue/raw_to_curated.py](src/glue/raw_to_curated.py) · logic in [weather_transforms.py](src/glue/weather_transforms.py)

Turns the nested JSON documents into a clean, tabular, columnar dataset:

- **Reads every raw file** under `raw/` (`recursiveFileLookup`)
- **Explodes** the parallel hourly arrays into one row per location and hour using `arrays_zip` + `explode`
- **Casts** ISO time strings to `timestamp` and derives a calendar **`date`**
- **Removes duplicate hours** (overlapping requests)
- **Imputes missing values** with a moving average over ±5 hours, **per location**
- **Runs the data-quality checks** and fails the job if any check fails
- **Writes Snappy Parquet**, partitioned by `date`, to `curated/` (full rebuild — idempotent re-runs)

### III. Glue Crawler → Data Catalog

A Glue Crawler scans `curated/` and registers the table in the **Glue Data Catalog** for Athena.

### IV. Glue Job #2 — Aggregate & store in Apache Iceberg

📄 [src/glue/aggregate_to_iceberg.py](src/glue/aggregate_to_iceberg.py)

- Reads the curated Parquet **directly from S3** (no dependency on the crawler having finished)
- Computes **daily** `avg` / `min` / `max` for all 7 metrics **per location and date**, plus the number of hours
- Writes the result to the **Apache Iceberg** table `weather_daily_summary` (partitioned by date) in the Glue Catalog — ACID transactions, schema evolution and time travel on S3

### V. Glue Job #3 — Upsert into Aurora PostgreSQL

📄 [src/glue/load_to_aurora.py](src/glue/load_to_aurora.py)

- Reads the Iceberg table with Spark SQL
- Takes the URL and credentials from a **Glue JDBC connection** at run time — **no credentials in code**
- **Upserts** in two steps: writes a staging table, then runs
  `INSERT … ON CONFLICT (latitude, longitude, date) DO UPDATE` into a target table with a primary key, in one
  transaction — re-runs update existing days instead of duplicating or dropping them

### VI. Consumption — Athena & QuickSight

- **Athena** queries the Iceberg table (and the curated table) directly on S3
- **QuickSight** builds an interactive dashboard on the aggregated data

---

## ⚙️ Orchestration with Step Functions

Two definitions are provided — one per ingestion option (`${…}` placeholders replace account-specific ARNs):

- [orchestration/pipeline_lambda.asl.json](orchestration/pipeline_lambda.asl.json)
- [orchestration/pipeline_ecs.asl.json](orchestration/pipeline_ecs.asl.json)

```mermaid
flowchart TD
    S([Start]) --> I["Ingestion<br/>Lambda Invoke  <i>or</i>  ECS RunTask (.sync)"]
    I --> J1["Glue: RawToCurated (.sync)<br/>fails on data-quality issues"]
    J1 --> P{{Parallel}}
    P --> C["Glue: StartCrawler<br/>(refresh catalog for Athena)"]
    P --> J2["Glue: AggregateToIceberg (.sync)"]
    J2 --> J3["Glue: LoadToAurora (.sync)"]
    C --> E([End])
    J3 --> E
```

**Design highlights**

- `.sync` **integrations** — the state machine waits for every Glue job / ECS task, so any failure fails the run
- **Retries** with exponential backoff + jitter on Lambda service errors, and on temporary Open-Meteo errors (`WeatherApiError`)
- **Parallel branch** — the crawler refresh runs alongside the aggregation → load chain; the chain reads S3 directly, so it does not depend on the crawler
- **Run parameters reach both ingestion options** — Lambda gets the state input as its event, ECS gets them as container environment variables
- **ECS task in a private subnet** (`AssignPublicIp: DISABLED`) on Fargate
- Uses the **JSONata** query language for state input/output

Example input:

```json
{ "latitude": 44.804, "longitude": 20.4651, "start_date": "2025-06-01", "end_date": "2025-08-31" }
```

---

## ✅ Data Quality

[`data_quality_issues()`](src/glue/weather_transforms.py) runs inside Glue job #1; any finding stops the pipeline
before bad data reaches the aggregate layer or the database.

| Check | Rule |
| --- | --- |
| Data present | at least one row |
| No duplicates | one row per (latitude, longitude, timestamp) |
| No gaps left | no nulls after imputation, no null timestamps |
| Plausible values | temperature −60…60 °C, humidity 0…100 %, pressure 850…1100 hPa, wind 0…200 km/h, no negative rain / snow |

---

## 🧪 Testing & CI

All tests run **without an AWS account**:

| Test file | What it covers | How |
| --- | --- | --- |
| [tests/test_ingestion.py](tests/test_ingestion.py) | input validation, API failures raise, one S3 key per request, Lambda and ECS entry points | `moto` fakes S3, the API is stubbed |
| [tests/test_transforms.py](tests/test_transforms.py) | flatten, date (regression test: 1 June ≠ 1 July), deduplication, imputation, data-quality checks, daily aggregates | local PySpark on [small fixture files](tests/fixtures/raw) |
| `test_upsert_against_real_postgres` | the exact upsert SQL of job #3: re-runs update, never duplicate | real PostgreSQL (service container in CI, Docker locally) |

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt                  # PySpark needs Java 11 or 17
pytest

# optional: the PostgreSQL upsert test
docker run -d --name pg -e POSTGRES_PASSWORD=weather -p 5432:5432 postgres:16
export POSTGRES_DSN=postgresql://postgres:weather@localhost:5432/postgres
pytest
```

**GitHub Actions** ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs on every push: `ruff` lint,
JSON validation of the state machines, the full test suite against a PostgreSQL service, and a Docker build of
the ingestion image.

---

## 📊 Results

> ⚠️ The screenshots and dashboard come from the original 2025 run. That version grouped by **day of month**
> (1–31) instead of by calendar date, so June, July and August values for the same day number were combined.
> The aggregation is fixed in the current code (see [Improvements After Review](#-improvements-after-review));
> the screenshots were not regenerated because the AWS resources are torn down.

### Amazon Athena — ad-hoc SQL on the Iceberg table

```sql
SELECT MAX(max_temperature) AS max_temp,
       MIN(min_temperature) AS min_temp
FROM   weather_data.weather_daily_summary;
```

| Query                         | Screenshot                                                                    |
| ----------------------------- | ----------------------------------------------------------------------------- |
| Min / max temperature         | [athena_min_max_temperature.png](docs/images/athena_min_max_temperature.png)   |
| Rain and snow days            | [athena_rain_and_snow_days.png](docs/images/athena_rain_and_snow_days.png)     |
| Day with maximum snowfall     | [athena_day_with_max_snowfall.png](docs/images/athena_day_with_max_snowfall.png) |

![Athena query example](docs/images/athena_min_max_temperature.png)

### Amazon QuickSight — "Analysis of Summer Months Weather in Belgrade, 2025"

The dashboard ([docs/quicksight_dashboard.pdf](docs/quicksight_dashboard.pdf)) includes:

- **Line chart** — daily max vs. min temperature in August (peak **37.4 °C**)
- **Bar chart** — average relative humidity by month (June / July / August)
- **KPI tiles** — average rain (mm), wind speed (m/s), surface pressure (hPa)
- **Heatmap** — average daily temperature across the summer months

---

## 🔐 Security & IAM

Each service runs under its **own dedicated IAM role**. Policies are documented in
[docs/iam_roles.md](docs/iam_roles.md), including notes on which statements are still broader than needed.

| Role                    | Used by       | Purpose                                                                  |
| ----------------------- | ------------- | ------------------------------------------------------------------------ |
| Lambda execution role   | AWS Lambda    | Call the API, write to S3, CloudWatch logs                               |
| ECS task execution role | ECS Fargate   | Pull image from ECR, write to S3, logs                                   |
| Glue role               | Glue jobs     | Read/write S3, Data Catalog, JDBC connection, Aurora credential secret   |
| Glue Crawler role       | Glue Crawler  | Scan the curated S3 prefix                                               |
| Step Functions role     | State machine | Invoke Lambda, run ECS tasks, start Glue jobs & crawler (`iam:PassRole`) |

Database credentials are never stored in code: Glue job #3 reads them from the Glue connection, which can be
backed by a Secrets Manager secret.

---

## 📁 Repository Structure

```
.
├── src/
│   ├── ingestion/
│   │   ├── weather_ingest.py        # shared: validate → call API → upload raw JSON
│   │   ├── lambda_function.py       # Lambda entry point
│   │   └── ecs_app.py               # ECS / Docker entry point
│   └── glue/
│       ├── weather_transforms.py    # pure PySpark logic + data-quality checks + upsert SQL
│       ├── raw_to_curated.py        # Glue job #1
│       ├── aggregate_to_iceberg.py  # Glue job #2
│       └── load_to_aurora.py        # Glue job #3
├── orchestration/
│   ├── pipeline_lambda.asl.json     # Step Functions: Lambda start
│   └── pipeline_ecs.asl.json        # Step Functions: ECS start
├── docker/
│   ├── Dockerfile                   # ingestion image (build from repo root)
│   └── requirements.txt
├── tests/                           # pytest: ingestion, transforms, upsert (+ fixtures)
├── docs/
│   ├── iam_roles.md                 # IAM roles & policies
│   ├── architecture_diagram.pptx
│   ├── quicksight_dashboard.pdf
│   └── images/                      # Athena query screenshots
├── .github/workflows/ci.yml         # lint + tests + Docker build on every push
├── requirements-dev.txt
└── pyproject.toml
```

---

## 🚀 How to Reproduce

<details>
<summary><b>Click to expand setup steps</b></summary>

1. **S3** — create a bucket (e.g. `your-bucket-name`) with prefixes `raw/`, `curated/`, `iceberg/`, `code/`, `JDBC/`.
   Upload `src/glue/weather_transforms.py` to `s3://<bucket>/code/`.
2. **Ingestion** (pick one or both)
   - *Lambda:* zip `weather_ingest.py` + `lambda_function.py`, add a Lambda Layer with `requests`, set the env var `S3_BUCKET_NAME`.
   - *ECS:* `docker build -f docker/Dockerfile -t weather-ingestion .` from the repo root, push to **ECR**, create an ECS Fargate cluster and a task definition with `S3_BUCKET_NAME`.
3. **Glue Data Catalog** — create a database (e.g. `weather_data`) and a **Glue Crawler** `curated_data` pointing at `s3://<bucket>/curated/`.
4. **Aurora** — create an **Aurora PostgreSQL Serverless** cluster with a `weather` database; keep the credentials in Secrets Manager.
5. **JDBC** — upload the PostgreSQL JDBC driver to `s3://<bucket>/JDBC/` and create a **Glue JDBC connection** to Aurora that uses the secret.
6. **Glue jobs** — create three jobs from `src/glue/`, each with `--extra-py-files s3://<bucket>/code/weather_transforms.py`:

   | Job name | Script | Parameters |
   | --- | --- | --- |
   | `RawToCurated` | `raw_to_curated.py` | `--BUCKET` |
   | `AggregateToIceberg` | `aggregate_to_iceberg.py` | `--BUCKET`, `--DATABASE`, `--datalake-formats iceberg` |
   | `LoadToAurora` | `load_to_aurora.py` | `--BUCKET`, `--DATABASE`, `--CONNECTION_NAME`, `--datalake-formats iceberg`, connection attached |

7. **IAM** — create the roles described in [docs/iam_roles.md](docs/iam_roles.md).
8. **Step Functions** — create a state machine from one of the two definitions, replacing the `${…}` placeholders.
9. **Run** the state machine with an input like the example above.
10. **Explore** results in Athena and build a QuickSight dataset on top of Aurora / Athena.
11. **Tear down** when done — the NAT gateway and VPC interface endpoints that a private-subnet setup needs keep charging by the hour even when nothing runs.

</details>

---

## 🔧 Improvements After Review

After the first version ran on AWS, I reviewed the code and fixed the following:

| Area | Before | After |
| --- | --- | --- |
| Daily aggregation | grouped by `dayofmonth()` (1–31): 1 June, 1 July and 1 August were averaged together | grouped by calendar **date** and location; regression test added |
| Imputation | moving average over ±5 *rows*, across all locations: after a gap in the data a missing value could be filled from a month later | ±5 *hours* of real time, per location (found by the new tests) |
| Failure handling | Lambda returned `statusCode: 500` but did not fail, so the pipeline continued with stale data; no HTTP timeout | every failure raises; timeout on the API call; Step Functions retries temporary API errors |
| ECS parameters | the container ignored the run input and always loaded January 2025 | parameters passed as environment variables by Step Functions |
| Raw layer | every run overwrote `raw/data.json` | one object per request (location + date range) |
| Orchestration | Job #2 read the catalog table while the crawler was still running; Job #3 ran without `.sync` | Job #2 reads S3 directly; every job is `.sync` |
| Database load | called "upsert" but used `overwrite` (table dropped and recreated each run) | staging table + `INSERT … ON CONFLICT` into a table with a primary key, in one transaction |
| Secrets | database password in the job script | credentials from the Glue connection; nothing in code |
| Configuration | bucket, paths, ARNs and account ID hardcoded | job parameters and `${…}` placeholders |
| Code quality | duplicated Lambda/ECS code, files without extensions, no tests | shared ingestion module, proper layout, pytest + ruff + GitHub Actions |

---

## ⚠️ Known Limitations

- The refactored code is tested locally and in CI but has not been re-deployed to AWS (resources torn down).
- Glue job #1 rebuilds the whole curated layer from all raw files on every run — fine for this data volume; a larger dataset would process only new raw files (job bookmarks or an Iceberg `MERGE`).
- Infrastructure is created by hand in the console; there is no infrastructure-as-code (Terraform / CDK) yet.
- The Glue role still has a broad inline `glue:*` statement (see [docs/iam_roles.md](docs/iam_roles.md)).
- Some resource names keep the original spelling `wheather` (S3 bucket, catalog database) from the AWS run.

---

## 💡 What I Learned

- Designing a **layered data lake** (raw → curated → aggregated) and why each layer exists
- Working with **nested JSON in Spark** — `arrays_zip`, `explode`, struct flattening
- Handling **missing data** with **window functions** instead of dropping rows — and partitioning the window correctly
- The benefits of **columnar formats** (Parquet + Snappy) and **partitioning** for query cost and speed
- How **Apache Iceberg** brings table semantics (ACID, schema evolution, time travel) to S3
- Connecting Glue/Spark to a **relational database via JDBC**, and implementing a real **upsert**
- Trade-offs between **Lambda vs. containers on Fargate** for ingestion workloads
- Building **resilient orchestration** with Step Functions: sync integrations, retries, parallel branches
- Configuring **IAM roles** per service and passing roles between services
- That a pipeline is only as trustworthy as its checks: **failing loudly**, **data-quality gates**, and **tests that run without the cloud**

---

## 👩‍💻 Author

**Yulia Nikitina** - aspiring Data Engineer, in collaboration with [Mateusz Cebularz](https://www.linkedin.com/in/mateusz-cebularz-4ba69591/), true Data & AI expert and great mentor!

🔗 [GitHub](https://github.com/julianikitina-14) · 💼 [LinkedIn](https://www.linkedin.com/in/yulia--nikitina/)
