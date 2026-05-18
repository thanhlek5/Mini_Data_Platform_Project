# AGENTS.md

## Project Overview

This project is an intern-ready Data Engineering portfolio project.

It builds a mini Lakehouse pipeline for NYC Taxi analytics using:

- Python
- PySpark
- Spark SQL
- Delta Lake
- Cloudflare R2
- Streamlit
- Render
- FastAPI mock API
- Faker-generated mock data
- Custom data quality checks
- Pipeline monitoring logs

The project follows a Bronze/Silver/Gold Lakehouse architecture.

---

## Project Goals

The goal is to demonstrate practical Data Engineering skills for internship applications:

1. Ingest data from multiple formats: Parquet, CSV, JSON, XML, and TXT.
2. Process data using PySpark and Spark SQL.
3. Store data in Bronze, Silver, and Gold layers using Delta Lake.
4. Generate mock data for drivers, rate cards, logs, and streaming events.
5. Build data quality checks and monitoring tables.
6. Build a Streamlit dashboard for business and data platform metrics.
7. Upload Gold outputs to Cloudflare R2.
8. Deploy the Streamlit dashboard on Render.
9. Keep the codebase clean, testable, and easy to explain in interviews.

---


## Environment rules

The whole project should be run inside the miniconda environment: 


```
conda activate Gotymex_project
```

if environment doesn't exist, create it:

```
conda create -n Gotymex_project python=3.11
conda activate Gotymex_project
pip install -r requirements.txt
```
Agents should assume that all Python scripts, PySpark jobs, FastAPI mock API, and Streamlit dashboard are executed inside this environment.

Do not create another environment unless explicitly requested.




## Architecture

The pipeline follows this flow:

```text
Raw Data Sources
    ↓
Bronze Layer
    ↓
Silver Layer
    ↓
Gold Layer
    ↓
Dashboard / R2 / Monitoring

Data layers:

data/raw/       - raw source files
data/bronze/    - raw Delta tables with ingestion metadata
data/silver/    - cleaned and validated Delta tables
data/gold/      - business-ready analytics tables
data/checkpoints/ - streaming checkpoints
Main Data Sources

The project uses both real and generated data.

Real/public data:

NYC Taxi Data       → Parquet
Taxi Zone Lookup    → CSV
Open-Meteo API      → JSON

Generated/mock data:

Driver Profiles     → CSV
Partner Rate Card   → XML
App Logs            → TXT
Streaming Events    → JSON
Repository Structure
src/                 - reusable pipeline logic
jobs/                - runnable pipeline entrypoints
scripts/             - data download and data generation scripts
mock_api/            - FastAPI mock API
app/                 - Streamlit dashboard
configs/             - local, R2, and Databricks config files
tests/               - unit tests
docs/                - project documentation
data/                - local raw/bronze/silver/gold data
deployment/          - Render and optional deployment files
.github/workflows/   - CI workflows
Folder Responsibilities
src/

Keep reusable pipeline logic here.

Use this folder for:

ingestion functions
transformation functions
Gold table builders
data quality checks
monitoring utilities
R2 upload/download utilities
Spark session utilities

Do not put one-off scripts here.

jobs/

Keep runnable pipeline orchestration files here.

Each job should call functions from src/.

Example pipeline order:

python jobs/01_ingest_bronze.py
python jobs/02_transform_silver.py
python jobs/03_build_gold.py
python jobs/04_run_data_quality.py
python jobs/05_build_monitoring.py
python jobs/06_upload_gold_to_r2.py
python jobs/07_run_streaming.py

Jobs should be thin orchestration files.
Do not place large transformation logic directly inside jobs/.

scripts/

Use this folder for data preparation tasks.

Examples:

scripts/download_taxi_data.py
scripts/fetch_weather_data.py
scripts/fetch_mock_api_data.py
scripts/data_generation/generate_driver_profiles.py
scripts/data_generation/generate_rate_card_xml.py
scripts/data_generation/generate_app_logs.py
scripts/data_generation/generate_streaming_events.py
scripts/data_generation/generate_all_fake_data.py

Scripts may write files into data/raw/.

mock_api/

Use this folder for the FastAPI mock API.

The mock API simulates REST API data sources for the pipeline.

Expected endpoints:

GET /health
GET /drivers
GET /drivers/{driver_id}
GET /trip-events
GET /trip-events/latest

Run mock API with:

uvicorn mock_api.main:app --reload --port 8000
app/

Use this folder for the Streamlit dashboard.

The dashboard should include two main sections:

Business Dashboard
Data Platform Dashboard

Business Dashboard should show:

- Daily revenue
- Top pickup zones
- Hourly demand
- Weather impact

Data Platform Dashboard should show:

- Data quality score
- Failed checks
- Rows processed
- Pipeline status

Run locally with:

streamlit run app/dashboard.py
tests/

Use this folder for unit tests.

Important tests:

test_clean_trips.py
test_data_quality.py
test_paths.py
test_gold_tables.py
test_schema_validation.py

Run tests with:

pytest tests/
Coding Rules

Follow these rules when editing the project:

Keep functions small and testable.
Do not hardcode file paths.
Read paths from configs/local.yaml.
Do not commit secrets.
Do not modify unrelated files.
Do not put production pipeline logic inside notebooks.
Do not mix dashboard code with pipeline logic.
Do not place data generation logic inside transformation modules.
Prefer PySpark DataFrame API for transformations.
Use Spark SQL mainly for analytics and Gold table queries.
Add or update tests when changing transformation or data quality logic.
Keep optional tools separate from the MVP.
Naming Conventions

Use clear and consistent names.

Data layers:

bronze_taxi_trips
bronze_taxi_zones
bronze_weather
bronze_drivers
bronze_rate_card
bronze_app_logs
bronze_streaming_events

silver_trips_cleaned
silver_zones_cleaned
silver_weather_hourly
silver_drivers_cleaned
silver_rate_card_cleaned
silver_app_logs_cleaned
silver_streaming_events_cleaned

gold_daily_revenue
gold_zone_demand
gold_hourly_demand
gold_weather_impact
gold_driver_performance
gold_data_quality_summary
gold_pipeline_monitoring

Function names should use verbs:

ingest_taxi_trips()
clean_trips()
build_daily_revenue()
run_data_quality_checks()
upload_gold_outputs_to_r2()
PySpark Guidelines

Use PySpark for large data processing.

Preferred style:

def clean_trips(df):
    return (
        df
        .filter("trip_distance > 0")
        .filter("fare_amount >= 0")
        .filter("pickup_datetime < dropoff_datetime")
    )

Avoid:

very long functions
duplicated transformation logic
collecting large Spark DataFrames to the driver
using pandas for large taxi trip data
hardcoded absolute paths
Delta Lake Guidelines

Use Delta Lake for:

Bronze tables
Silver tables
Gold tables
Data quality results
Pipeline monitoring logs

During local development, overwrite mode is acceptable.

For future incremental loads, prefer:

append mode
partitioning
checkpointing
schema enforcement
Data Quality Rules

Data quality checks should validate rules such as:

trip_distance > 0
fare_amount >= 0
total_amount >= fare_amount
pickup_datetime < dropoff_datetime
PULocationID is not null
DOLocationID is not null
no duplicated trip_id
valid payment_type

Data quality output should include:

check_name
table_name
status
total_records
failed_records
failed_percentage
checked_at

Store results in:

data/gold/data_quality_summary/

or a Delta table named:

dq_check_results
Monitoring Rules

Each pipeline job should log:

run_id
pipeline_name
status
rows_read
rows_written
duration_seconds
error_message
latest_ingestion_time

Main monitoring tables:

pipeline_run_logs
gold_pipeline_monitoring

Use monitoring data in the Streamlit Data Platform Dashboard.

Cloudflare R2 Rules

Cloudflare R2 is used as a cost-effective S3-compatible object storage layer.

For the prototype:

Process data locally
Build Gold outputs locally
Upload dashboard-ready Gold outputs to R2
Let Streamlit read Gold outputs from R2

Do not store credentials in source code.

Read R2 credentials from environment variables:

R2_ACCOUNT_ID
R2_ACCESS_KEY_ID
R2_SECRET_ACCESS_KEY
R2_BUCKET_NAME
R2_ENDPOINT_URL
Deployment Rules

The main dashboard deployment target is Render.

Render should run:

streamlit run app/dashboard.py --server.port $PORT --server.address 0.0.0.0

Vercel is optional and should only be used for:

landing page
frontend-only portfolio page
project showcase page

Do not use Vercel to host the Streamlit server directly.

MVP Scope

Prioritize this first:

1. Local PySpark pipeline
2. Bronze/Silver/Gold layers
3. NYC Taxi Parquet ingestion
4. Taxi Zone CSV ingestion
5. Weather JSON ingestion
6. Driver CSV mock data
7. Basic Gold tables
8. Data quality checks
9. Streamlit dashboard
10. README and screenshots
Future Enhancements

Only add these after the MVP works:

1. XML rate card ingestion
2. TXT app logs ingestion
3. Pipeline monitoring dashboard
4. R2 upload
5. Render deployment
6. Spark Structured Streaming
7. FastAPI mock API
8. Databricks deployment
9. Kafka or Redpanda
10. Vercel landing page
Commands

Install dependencies:

pip install -r requirements.txt

Generate fake data:

python scripts/data_generation/generate_all_fake_data.py

Run mock API:

uvicorn mock_api.main:app --reload --port 8000

Run pipeline:

python jobs/01_ingest_bronze.py
python jobs/02_transform_silver.py
python jobs/03_build_gold.py
python jobs/04_run_data_quality.py
python jobs/05_build_monitoring.py

Run dashboard:

streamlit run app/dashboard.py

Run tests:

pytest tests/

Run lint:

ruff check src jobs scripts app tests
Do Not Do

Do not:

- commit `.env`
- commit large raw data files
- hardcode local absolute paths
- put all logic in notebooks
- mix Streamlit dashboard logic with PySpark pipeline logic
- use pandas for large trip transformations
- add Kafka before file-based streaming works
- add Databricks before the local pipeline works
- deploy Streamlit to Vercel as the primary deployment target
Agent Behavior

When making changes:

Read the relevant files first.
Modify the smallest possible set of files.
Keep the current folder structure.
Add tests for new transformation logic.
Update README or docs only when behavior changes.
Prefer simple working code over over-engineered abstractions.
Preserve the intern portfolio scope of the project.

This project should stay practical, explainable, and demo-friendly.