# UK Weather Data Pipeline (Airflow + DuckDB + Parquet)

A scheduled batch pipeline that pulls daily weather for five UK cities from the free [Open-Meteo](https://open-meteo.com/) historical API, validates it, and loads it into a warehouse table and a partitioned Parquet lake. It is designed to be re-runnable, observable and safe when the source misbehaves.

```mermaid
flowchart LR
    A[Open-Meteo API] -->|retry + backoff| B[extract.py]
    B --> C[(data/raw<br/>untouched JSON)]
    B --> D[validate.py<br/>row rules + batch checks]
    D -->|bad rows| E[(weather_rejected)]
    D -->|valid rows| F[load.py<br/>idempotent upsert]
    F --> G[(DuckDB<br/>weather_daily)]
    F --> H[(Parquet<br/>partitioned by city)]
    F --> I[(pipeline_runs log)]
    J[Airflow DAG<br/>@daily] -. triggers .-> B
```

## Engineering decisions

| Problem | Design |
| --- | --- |
| API fails or times out | Retries with exponential backoff in code, plus task-level retries in Airflow |
| Source data is wrong or incomplete | Row rules (temperature range, max >= min, no negatives, no duplicate keys) quarantine bad rows into `weather_rejected`; batch rules fail the run if rows are missing or more than 5% are rejected, and nothing is loaded |
| A run is repeated or backfilled | Load is an upsert on `(city, date)`, so re-running never duplicates rows |
| Source corrects past values | Each run re-fetches a rolling 7-day window, and the upsert overwrites with the corrected values |
| Need to audit or replay | The raw API response is stored unchanged under `data/raw/<city>/` |
| Need to know what happened | Every run is recorded in `pipeline_runs` with status, rows loaded and rows rejected |
| Retrying cannot fix bad data | In the DAG, a data quality failure fails the task immediately instead of retrying |
| API publishes with a delay | The window ends 5 days before the run date (`ARCHIVE_LAG_DAYS`) |

## Project layout

```
src/weather_pipeline/   extract.py  validate.py  load.py  pipeline.py  config.py
dags/weather_daily.py   Airflow DAG (TaskFlow API)
tests/                  11 tests: parsing, retries, validation rules, idempotency, failure behaviour
analysis/queries.sql    rolling averages, wettest month, pipeline health
```

## Run it

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

make test                                   # runs offline, uses a fake API
make run                                    # live fetch of the latest window
make backfill START=2024-01-01 END=2024-12-31
make summary                                # rows loaded, runs, rejects, rainfall and temperature per city
```

With Docker installed, `make airflow` starts a local Airflow at http://localhost:8080 with the DAG `uk_weather_daily` mounted.

## What the tests prove

- retries happen with the expected backoff and give up cleanly
- malformed API payloads are rejected
- every validation rule fires on the right input
- running the same window twice leaves the row count unchanged, and a corrected value overwrites the old one
- a bad batch loads zero rows, is written to the quarantine table, and is logged as `failed_data_quality`

## Run it on GitHub without installing anything

In the repo's **Actions** tab, choose **live-run**, click **Run workflow**, and open the finished run. Its summary page shows the rows loaded, a second run proving no duplicates were created, and per-city temperature and rainfall.

## Status

The pipeline logic (extraction with retries, validation, quarantine, idempotent load, Parquet export) is covered by the 11 automated tests, which run offline against a fake API and pass in CI. The Airflow DAG and `docker-compose.yml` are provided as a local development setup. After a live run, `analysis/queries.sql` produces rolling temperature averages, the wettest month per city and a pipeline health report.

## Possible extensions

- Load to BigQuery or S3 instead of local files
- Add a dbt layer on top of `weather_daily`
- Add alerting on failed runs (email or Slack callback in Airflow)
