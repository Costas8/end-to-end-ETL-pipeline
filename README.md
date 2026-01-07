OPEN-METEO GLOBAL WEATHER ETL PIPELINE
=====================================

This project is an end-to-end Python ETL pipeline that ingests global weather data from the Open-Meteo API,
validates and processes the data, and loads analytics-ready results into PostgreSQL. It was built as a
portfolio project to demonstrate practical data engineering skills using tools and patterns commonly found
in real-world systems.

The pipeline runs entirely locally and is designed to be Windows-friendly using Docker and Python.

----------------------------------------------------------------

PROJECT OVERVIEW
----------------

The goal of this project was to go beyond a simple script and instead build a realistic data pipeline that
focuses on reliability, data quality, and observability.

This project demonstrates:

- Incremental data ingestion from a public API
- A medallion-style data architecture (raw, curated, processed)
- Data validation, quarantine, and quality metrics
- Idempotent database writes using PostgreSQL UPSERTs
- ETL run tracking with success and failure states
- A simple analytics dashboard built with Streamlit

----------------------------------------------------------------

PIPELINE ARCHITECTURE
---------------------

Open-Meteo API
    ↓
Raw Layer 
    data/raw/
    - Raw JSON responses from the API
    - Stored for auditing and potential reprocessing

    ↓

Staging Layer 
    data/staging/
    - Cleaned and normalized Parquet files
    - Schema-aligned and validation-ready

    ↓

Processed Layer 
    PostgreSQL
    - Hourly fact tables
    - Aggregated analytical views
    - Data quality and pipeline metrics

    ↓

Streamlit Dashboard

NOTE:
The processed (gold) layer is intentionally stored in PostgreSQL rather than as flat files. This mirrors
real production systems where curated data typically lives in a data warehouse.

----------------------------------------------------------------

TECH STACK
----------

- Python 3.12
- Pandas
- Requests
- PostgreSQL
- SQLAlchemy + psycopg
- Docker & Docker Compose
- Streamlit
- PyArrow (Parquet)

----------------------------------------------------------------

KEY FEATURES
------------

INCREMENTAL INGESTION
- Tracks the latest ingested timestamp per city
- Only pulls new or missing data on subsequent runs
- Prevents duplicate processing
- Uses PostgreSQL UPSERTs for idempotent loads

MEDALLION DATA DESIGN
- Raw layer stores untouched API responses
- Staging layer stores cleaned and structured Parquet files
- Processed layer stores analytics-ready tables and views in PostgreSQL

DATA QUALITY AND VALIDATION
- Sanity checks on weather metrics (e.g. humidity and temperature ranges)
- Invalid records are safely quarantined
- Per-run and per-city data quality metrics are recorded
- No silent data loss or corruption

PIPELINE OBSERVABILITY
- Each ETL run is tracked with status, duration, and row counts
- Failures are captured with clear error messages
- Pipeline health is queryable and visible in the dashboard

DASHBOARD
- Filter data by city
- Adjustable lookback window
- View latest observations and daily aggregates
- Inspect pipeline health and data quality metrics

----------------------------------------------------------------

HOW TO RUN THE PROJECT
----------------------

PREREQUISITES
- Docker Desktop installed and running
- Python 3.12 installed
- PowerShell (Windows)

STEP 1: START POSTGRESQL
From the project root directory, run:

docker compose up -d

This starts PostgreSQL inside a Docker container.

----------------------------------------------------------------

STEP 2: CREATE AND ACTIVATE THE VIRTUAL ENVIRONMENT

If the virtual environment does not exist yet:

python -m venv .venv

Activate it:

.\.venv\Scripts\Activate.ps1

----------------------------------------------------------------

STEP 3: INSTALL DEPENDENCIES

pip install -r requirements.txt
pip install -r dashboards\requirements.txt

----------------------------------------------------------------

STEP 4: RUN THE ETL PIPELINE

python -m etl.main

This will:
- Pull weather data for all configured cities
- Validate and clean the data
- Load it into PostgreSQL
- Record ETL run metadata and data quality metrics

----------------------------------------------------------------

STEP 5: LAUNCH THE DASHBOARD

streamlit run dashboards\streamlit_app.py

Open the provided URL in your browser to explore the data.

----------------------------------------------------------------

SANITY CHECKS
-------------

During development, controlled sanity checks were used by intentionally injecting invalid data to verify that:
- Validation logic works correctly
- Invalid data is quarantined
- Data quality metrics are accurate
- Pipeline failures do not corrupt existing data

These checks are removed after validation.

----------------------------------------------------------------

WHY THIS PROJECT
----------------

This project was built to reflect how data engineering procedures occur:

- Incremental processing
- Clear separation between raw, staging, and curated data
- Emphasis on data quality and observability
- Warehouse-based analytics design


