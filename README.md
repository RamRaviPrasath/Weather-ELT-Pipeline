# Weather ELT Pipeline

A daily ELT pipeline that pulls weather data for four Tamil Nadu cities from the **Open-Meteo API**, lands the raw JSON in **Amazon S3**, loads it into **Snowflake** and models it with **dbt**, orchestrated by **Apache Airflow**.

## Highlights

- **Daily scheduled DAG** with automatic retries
- **Raw JSON kept in S3**, partitioned by run date
- **Schema-on-read:** JSON loaded into a Snowflake `VARIANT` column
- **Deduplication** on city and date, keeping the latest load
- **dbt data tests** for missing values and unexpected city names
- **Astronomer Cosmos** runs each dbt model as an Airflow task

## Architecture

```mermaid
flowchart LR
    A[Open-Meteo API] -->|Python task| B[(Amazon S3<br/>raw JSON)]
    B -->|COPY INTO| C[(Snowflake RAW)]
    C --> D[weather_stage]
    D --> E[daily_city_weather]
    E --> F[city_monthly_summary]
```

## Tech Stack

| Layer | Tools |
|---|---|
| Source | Open-Meteo Forecast API |
| Orchestration | Apache Airflow 3, Docker Compose |
| Data lake | Amazon S3 |
| Warehouse | Snowflake |
| Transformation | dbt, Astronomer Cosmos |
| Language | Python, SQL |

## Data Models

Cities: Erode, Chennai, Coimbatore and Madurai.

| Model | Description |
|---|---|
| `weather_stage` | Parses the JSON; one row per city per day |
| `daily_city_weather` | Max, min and average temperature, rainfall and rainy-day flag |
| `city_monthly_summary` | Monthly average and peak temperature, total rain and rainy days |

## Getting Started

<details>
<summary>Setup instructions (click to expand)</summary>

### Prerequisites

Docker (at least 4 GB RAM), an AWS S3 bucket and a Snowflake account.

### 1. Prepare Snowflake

Create the database `WEATHER` with schemas `RAW` and `CLEAN`, an external stage `WEATHER.RAW.S3_STAGE` pointing to `s3://<bucket>/raw/`, and this table:

```sql
CREATE TABLE WEATHER.RAW.WEATHER_RAW (
    payload   VARIANT,
    fila_name STRING,
    loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

Set your bucket name in `dags/weather_etl.py`.

### 2. Start Airflow

```bash
cd airflow-weather
docker compose up airflow-init     # first time only
docker compose up -d
```

### 3. Add connections

Open http://localhost:8080 (local default login: `airflow` / `airflow`) and create:

| Connection ID | Type |
|---|---|
| `weather_aws_s3` | Amazon Web Services |
| `weather_snowflake` | Snowflake |

### 4. Run

Unpause the `weather-pipeline` DAG, or trigger it manually.

</details>

## Project Structure

```
airflow-weather/
├── dags/
│   ├── weather_etl.py          # Extract, load, transform
│   └── dbt/dbt_weather_port/   # dbt models and tests
├── docker-compose.yaml
└── Dockerfile
```

## Limitations and Next Steps

- Values come from the forecast API; use the historical API for observed weather and backfills.
- Move the city list and bucket name to configuration.
- Add Snowflake setup scripts and failure alerts.
- Use incremental dbt models.
- Build a dashboard on the monthly summary.