# CDEBite Unified Data Platform

A multi-source data platform for CDEBite, an on-demand food delivery company. It pulls data from three disconnected systems into a single S3 data lake, loads it into Databricks bronze tables, and models it into analytics-ready silver and gold layers with dbt.

- **Client:** CDEBite (Lisbon, Portugal)
- **Role:** Consulting Data Engineer
- **Domain:** On-demand food delivery (Lisbon, Porto, Braga, Coimbra)

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Architecture](#2-architecture)
3. [Data Sources](#3-data-sources)
4. [Tools and Technology](#4-tools-and-technology)
5. [Project Structure](#5-project-structure)
6. [Data Lake Layout](#6-data-lake-layout)
7. [Pipeline Walkthrough](#7-pipeline-walkthrough)
8. [Setup Guide](#8-setup-guide)
9. [CI/CD](#9-cicd)
10. [Transformation Layer (dbt)](#10-transformation-layer-dbt)
11. [Known Limitations and Next Steps](#11-known-limitations-and-next-steps)

---

## 1. Project Overview

### Background

CDEBite connects customers on its mobile and web apps with local restaurants and couriers. As order volume grew, operational data ended up scattered across tools that were not designed to work together:

- Transactional records in **Supabase PostgreSQL**
- High-frequency clickstream and courier telemetry in **AWS S3** (partitioned Parquet)
- Commercial and operational trackers maintained by hand in **Four Google Sheets**

### Business Problems

| Problem | Why it hurts |
|---|---|
| **Unclear order profitability** | Payment retries, promo discounts, changing commission rates, courier shift and bonus costs, and refunds live in different systems, so net contribution margin per order cannot be calculated reliably. |
| **Unexplained delivery delays** | Teams cannot tell whether late or cancelled orders come from restaurant prep time, courier transit, shift coverage gaps, or peak-hour congestion. |
| **Unverified marketing and funnel performance** | No view of which promo codes drive repeat orders versus one-off discount use, or where users drop off between app and checkout. |
| **Reliability and reconciliation friction** | Inconsistent spreadsheet formats, duplicate GPS and payment retries, late-arriving partitions, and changing contract terms produce conflicting reports. |

### Objective

Build a unified platform that:

1. Extracts all 11 entities from the 3 source systems into **one landing zone (S3)**.
2. Loads them incrementally into **Databricks bronze tables** with Auto Loader.
3. Cleans, deduplicates and models them into a **dimensional model** (silver and gold) with dbt, so finance, operations and marketing can answer the questions above.
4. Provisions all cloud infrastructure as code with **Terraform**, and orchestrates everything with **Airflow**.

---

## 2. Architecture

```mermaid
flowchart LR
    subgraph Sources
        PG[(Supabase PostgreSQL<br/>6 transactional tables)]
        S3SRC[(Source S3 bucket<br/>App events and GPS pings<br/>partitioned Parquet)]
        GS[Google Sheets<br/>4 operational trackers]
    end

    SSM[AWS SSM<br/>Parameter Store]
    SSM -. DB credentials .-> EXT

    subgraph Airflow["Orchestration: Apache Airflow (Docker, CeleryExecutor)"]
        EXT[Extract tasks<br/>Python]
        ING[Ingestion tasks<br/>DatabricksRunNowOperator]
        DBT[dbt build]
        EXT --> ING --> DBT
    end

    PG --> EXT
    S3SRC --> EXT
    GS --> EXT

    subgraph Lake["AWS S3 Data Lake: cdebite-unified-lake (Terraform)"]
        RAW[raw/postgres/<br/>raw/events_streams/<br/>raw/google_api/]
    end

    EXT --> RAW

    subgraph DBX["Databricks (Unity Catalog: cdebite)"]
        AL[Auto Loader<br/>cloudFiles + availableNow]
        BR[(bronze)]
        SV[(silver)]
        GD[(gold)]
        AL --> BR --> SV --> GD
    end

    RAW --> AL
    ING -. triggers jobs .-> AL
    DBT -. runs models .-> SV
    GD --> BI[Dashboards and analytics]
```

**Flow in one line:** Sources → S3 raw landing zone → Databricks bronze (Auto Loader) → dbt silver and gold → analytics.

Each source has its own extract task and its own Databricks ingestion job. The three branches run in parallel, and `dbt build` only starts after all three ingestion jobs succeed.

---

## 3. Data Sources

| # | Source | Location | Format | Entities | Pattern |
|---|---|---|---|---|---|
| 1 | Supabase PostgreSQL | Transactional DB (credentials in AWS SSM) | Database tables | `users`, `restaurants`, `orders`, `order_items`, `payments`, `couriers` | Full table extract per run |
| 2 | AWS S3 events and telemetry | Source S3 bucket, `year=/month=/day=` partitions | Parquet | `app_events`, `driver_gps_pings` | File-by-file copy, grouped by month |
| 3 | Google Sheets | 4 operational spreadsheets | Spreadsheet | Courier shifts and incentives, marketing campaigns and promos, support refunds and disputes, restaurant commission contracts | Static datasets, full read |

---

## 4. Tools and Technology

| Layer | Tool | Why it was chosen |
|---|---|---|
| Infrastructure as code | **Terraform** (AWS and Databricks providers) | Reproducible, version-controlled provisioning of the S3 lake, IAM roles and Databricks storage access. Remote state lives in S3 with native lockfile locking. |
| Storage / landing zone | **AWS S3** | Cheap, durable, and shared by all three sources, which gives one consistent landing pattern. Versioning is enabled for recovery. |
| Credentials | **AWS SSM Parameter Store** | Database credentials are fetched at runtime and never stored in code. |
| Orchestration | **Apache Airflow** | Dependency management, retries, scheduling, and email alerts on success, failure and retry. |
| Extraction | **Python** (pandas, pyarrow, psycopg2, gspread, boto3 via Airflow AWS hooks) | Flexible connectors for three very different source types, writing a uniform Parquet output. |
| Ingestion | **Databricks Auto Loader** | Incremental, exactly-once file ingestion with schema tracking and checkpoints. `availableNow` triggers make it batch-friendly and cost-efficient. |
| Catalog and governance | **Databricks Unity Catalog** | Central governance and a clear catalog/schema/table hierarchy. |
| Transformation | **dbt (dbt-databricks)** | SQL-based modelling, testing and documentation for silver and gold layers. |
| Data format | **Parquet** | Columnar, compressed, schema-preserving, and natively supported by Auto Loader. |
| Code quality | **Ruff** and **SQLFluff** | Automated Python and SQL linting on every pull request. |
| CI/CD | **GitHub Actions** | Lint on PR, build and push Docker image on merge to `main`. |
| Containerisation | **Docker** | One image for all Airflow services with dependencies baked in. |

---

## 5. Project Structure
.
cdebite-unified-platform/
├── .github/
│   └── workflows/
│       ├── ci.yml                    # Lint Python and SQL on pull requests
│       └── cd.yml
├── config
│   ├── airflow.cfg
│   └── tables.json
├── dags
│   └── include
│       ├── notification.py
│       ├── postgres_connector.py
│       └── s3_connector.py
│   ├── extract.py
│   ├── extraction_dag.py
├── dbt
│   └── cdebite_dbt
│       ├── analyses
│       ├── macros
│       │   └── generate_schema_name.sql
│       ├── models
│       │   ├── gold
│       │   │   ├── dim_couriers.sql
│       │   │   ├── dim_couriers.yml
│       │   │   ├── dim_marketing_campaigns.sql
│       │   │   ├── dim_marketing_campaigns.yml
│       │   │   ├── dim_restaurant_contracts.sql
│       │   │   ├── dim_restaurant_contracts.yml
│       │   │   ├── dim_restaurants.sql
│       │   │   ├── dim_restaurants.yml
│       │   │   ├── dim_users.sql
│       │   │   ├── dim_users.yml
│       │   │   ├── fct_app_events.sql
│       │   │   ├── fct_app_events.yml
│       │   │   ├── fct_courier_shifts.sql
│       │   │   ├── fct_courier_shifts.yml
│       │   │   ├── fct_driver_gps_pings.sql
│       │   │   ├── fct_driver_gps_pings.yml
│       │   │   ├── fct_order_items.sql
│       │   │   ├── fct_order_items.yml
│       │   │   ├── fct_orders.sql
│       │   │   ├── fct_orders.yml
│       │   │   ├── fct_payments.sql
│       │   │   ├── fct_payments.yml
│       │   │   ├── fct_support_tickets.sql
│       │   │   └── fct_support_tickets.yml
│       │   └── silver
│       │       ├── event_streams
│       │       │   ├── app_events.sql
│       │       │   ├── app_events.yml
│       │       │   ├── driver_gps_pings.sql
│       │       │   ├── driver_gps_pings.yml
│       │       │   └── sources.yml
│       │       ├── postgres
│       │       │   ├── couriers.sql
│       │       │   ├── couriers.yml
│       │       │   ├── order_items.sql
│       │       │   ├── order_items.yml
│       │       │   ├── orders.sql
│       │       │   ├── orders.yml
│       │       │   ├── payments.sql
│       │       │   ├── payments.yml
│       │       │   ├── restaurants.sql
│       │       │   ├── restaurants.yml
│       │       │   ├── sources.yml
│       │       │   ├── users.sql
│       │       │   └── users.yml
│       │       └── spreadsheets
│       │           ├── courier_shifts_incentives.sql
│       │           ├── courier_shifts_incentives.yml
│       │           ├── marketing_campaigns_promos.sql
│       │           ├── marketing_campaigns_promos.yml
│       │           ├── restaurant_commission_contracts.sql
│       │           ├── restaurant_commission_contracts.yml
│       │           ├── sources.yml
│       │           ├── support_refunds_disputes.sql
│       │           └── support_refunds_disputes.yml
│       ├── package-lock.yml
│       ├── packages.yml
│       ├── seeds
│       ├── snapshots
│       └── tests
│       ├── dbt_project.yml
│       ├── README.md
├── infrastructure
│   └── terraform
│       ├── backend.tf
│       ├── data_lake.tf
│       ├── databricks_storage_credentials.tf
│       ├── external_loaction.tf
│       ├── iampolicy.tf
│       ├── iamrole.tf
│       ├── providers.tf
│       └── variables.tf
├── docker-compose.yml
├── Dockerfile
├── README.md
├── plugins
├── requirements.txt
├── requirements_ci.txt


---

## 6. Data Lake Layout

All three sources land in the same bucket, `s3://cdebite-unified-lake/`, under a consistent key pattern:

```text
raw/{source}/{table}/{table}_{load_timestamp}.parquet
```

| Source | S3 prefix | Bronze table |
|---|---|---|
| PostgreSQL | `raw/postgres/{table}/` | `cdebite.bronze.postgres_{table}` |
| S3 events and telemetry | `raw/events_streams/{entity}/` | `cdebite.bronze.events_{entity}` |
| Google Sheets | `raw/google_api/{sheet}/` | `cdebite.bronze.google_{sheet}` |

Every extracted file carries two metadata columns added during extraction:

- `load_time`: UTC timestamp of the extraction
- `source`: origin system (`postgres`, `s3`, `google_api`)

Terraform state is stored in the same bucket under `terraform/state/`.

---

## 7. Pipeline Walkthrough

DAG: **`cdebite_data_pipeline`** (daily, no catchup, 2 retries with a 45 second delay)

```text
postgres_extraction      >> postgres_ingestion      ┐
events_extraction        >> events_ingestion        ├─>  dbt_build
spreadsheets_extraction  >> spreadsheets_ingestion  ┘
```

### Step 1: Extract (Python, Airflow `PythonOperator`)

- **PostgreSQL:** Credentials are read from SSM. All tables are read in one read-only `REPEATABLE READ` transaction, using server-side cursors and configured column lists from `config/tables.json`. Each table is written to S3 as Parquet, and a failure in one table is isolated with a savepoint and reported at the end.
- **S3 events:** Source Parquet files are discovered by prefix, grouped by `year/month`, enriched with metadata and copied into the raw zone.
- **Google Sheets:** Each worksheet is read via a service account, with the header row as columns, and written as Parquet.

### Step 2: Ingest to bronze (Databricks Auto Loader)

Each source has a Databricks job that loops over its tables and runs Auto Loader. Only the source path and table name differ between sources. Example for PostgreSQL:

```python
postgres_tables = ["couriers", "order_items", "orders", "payments", "restaurants", "users"]

source_base = "s3://cdebite-unified-lake/raw/postgres/"
state_base = "/Volumes/cdebite/bronze/autoloader_state/postgres"

for table in postgres_tables:
    source_path = f"{source_base}{table}/"
    schema_location = f"{state_base}/{table}/schema"
    checkpoint_location = f"{state_base}/{table}/checkpoint"

    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", schema_location)
        .load(source_path)
    )

    query = (
        df.writeStream
        .option("checkpointLocation", checkpoint_location)
        .trigger(availableNow=True)
        .toTable(f"cdebite.bronze.postgres_{table}")
    )
    query.awaitTermination()
```

Key points:

- `cloudFiles.schemaLocation` tracks and evolves the schema for each table.
- `checkpointLocation` records which files have already been processed, so reruns only pick up new files.
- `trigger(availableNow=True)` processes everything available and then stops, so the job behaves like a batch.
- Each table has its own schema and checkpoint folder in a Unity Catalog Volume.
- Airflow triggers each job with `DatabricksRunNowOperator`, using job IDs stored as Airflow Variables.

### Step 3: Transform (dbt)

`dbt build` runs the silver and gold models and their tests after all ingestion jobs finish. See [Section 10](#10-transformation-layer-dbt).

### Alerts

Email notifications are sent on task success, failure and retry (`include/notification.py`), including the DAG, task, run ID, try number and a log link.

---

## 8. Setup Guide

### Prerequisites

- Docker and Docker Compose
- Terraform 
- AWS CLI with a configured profile
- A Databricks workspace with Unity Catalog enabled
- A Supabase PostgreSQL database, with credentials stored in AWS SSM
- A Google Cloud service account with access to the four Google Sheets
- Python 3.12

### Step 1: Clone the repository

```bash
git clone <your-repo-url>
cd cdebite-unified-platform
```

### Step 2: Provision infrastructure with Terraform

> The backend bucket (`cdebite-unified-lake`) holds the Terraform state. On a fresh account, create the bucket first with a local backend provisioned by terraform, then migrate state with `terraform init -migrate-state`.

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

Create `terraform/terraform.tfvars` (git-ignored) with values for the variables used in the `.tf` files, for example:

```hcl
aws_region           = "eu-central-1"
aws_personal_profile = "<aws-profile-name>"
databricks_host      = "https://<workspace>.cloud.databricks.com"
databricks_profile   = "<databricks-cli-profile>"
databricks_role_name = "<iam-role-name>"
```

You then create the versioned S3 data lake and the IAM role Databricks that will be used to read it.

### Step 3: Configure Databricks

1. Create the Unity Catalog objects: catalog `cdebite`, schema `bronze`, and a Volume `autoloader_state` for schema and checkpoint files.
2. Register the S3 bucket as an external location, using the IAM role created by Terraform.
3. Create one Auto Loader notebook per source (postgres, events, spreadsheets) using the pattern in [Section 7](#step-2-ingest-to-bronze-databricks-auto-loader).
4. Create a Databricks Job for each notebook and note the three job IDs.

### Step 4: Create the Airflow environment file

Create a `.env` file in the project root (git-ignored):

```env
AIRFLOW_UID=50000
FERNET_KEY=<generated-fernet-key>
AIRFLOW__API_AUTH__JWT_SECRET=<random-secret>
SMTP_USER=<gmail-address>
SMTP_PASSWORD=<gmail-app-password>
```

Generate a Fernet key with:

```bash
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### Step 5: Add credentials and config

- Place the Google service account key at `credentials/google-service-account.json`.
- Define the tables and columns to extract in `config/tables.json`.
- Make sure `~/.dbt/profiles.yml` exists with your Databricks connection.

### Step 6: Start Airflow

```bash
docker compose build
docker compose up airflow-init
docker compose up -d
```

Open the UI at `http://localhost:8080` (default login `airflow` / `airflow`).

### Step 7: Configure Airflow Connections and Variables

**Connections**

| Connection ID | Type | Purpose |
|---|---|---|
| `cdebite-aws` | Amazon Web Services | Reads SSM credentials and the source S3 bucket |
| `personal_unified-platform` | Amazon Web Services | Writes to the destination data lake |
| `databricks_default` | Databricks | Triggers Databricks jobs |

**Variables**

| Variable | Description |
|---|---|
| `REGION` | AWS region (e.g. `eu-central-1`) |
| `DB_SSM_PARAMETER` | SSM parameter name holding the Postgres credentials JSON |
| `SOURCE_BUCKET` | Source S3 bucket with event and telemetry Parquet |
| `DESTINATION_BUCKET` | Data lake bucket (`cdebite-unified-lake`) |
| `DESTINATION_PREFIX` | Destination prefix |
| `POSTGRES_INGESTION_JOB_ID` | Databricks job ID for Postgres ingestion |
| `EVENTS_INGESTION_JOB_ID` | Databricks job ID for events ingestion |
| `SPREADSHEETS_INGESTION_JOB_ID` | Databricks job ID for spreadsheet ingestion |

The Postgres SSM parameter must be a JSON string with the keys `host`, `port`, `database_name`, `username`, `password` and optionally `sslmode`.

### Step 8: Run the pipeline

Unpause `cdebite_data_pipeline` in the Airflow UI and trigger it manually, or wait for the daily schedule. Check that the three `*_extraction` tasks finish, the Databricks jobs populate `cdebite.bronze.*`, and `dbt_build` completes.

### Local linting

```bash
pip install -r requirements_ci.txt
ruff check .
cd dbt/cdebite_dbt && sqlfluff lint models/
```

---

## 9. CI/CD

| Workflow | Trigger | What it does |
|---|---|---|
| **CI** (`ci.yml`) | Pull request opened, updated or reopened | Installs dependencies, runs `ruff check .` and `sqlfluff lint models/`. Older runs for the same PR are cancelled. Uses read-only permissions. |
| **CD** (`cd.yml`) | Push to `main` | Builds the Docker image with Buildx (GitHub Actions cache) and pushes it to Docker Hub as `cdebite-unified-platform`. |

Required GitHub secrets: `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN`.

---

## 10. Transformation Layer (dbt)

dbt turns the raw bronze tables into trusted silver and gold models: cleaning, deduplication, standardisation and the dimensional model that supports the profitability, delivery performance and marketing funnel analysis.

Bronze tables are declared as dbt sources, with freshness checks on the Postgres tables.

For models, tests, naming conventions and run instructions, see the dedicated dbt README: [`dbt/cdebite_dbt/README.md`](dbt/cdebite_dbt/README.md)

---

## 11. Known Limitations and Next Steps

- The Postgres extract is a **full refresh** each run. Incremental extraction using `updated_at` would reduce load as data grows.
- Docker Compose is for local development. A production deployment would need managed Airflow or Kubernetes, centralized secrets management (AWS SSM Parameter Store), and non-default credentials.
- Add a data quality layer (row count reconciliation between source and bronze).
- Add dashboards on top of the gold layer for finance, operations and marketing.

---

## Author
Madina, Data Engineer
