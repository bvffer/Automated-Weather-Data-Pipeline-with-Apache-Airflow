# Automated Weather Data Pipeline with Apache Airflow

[![Tests](https://github.com/bvffer/Automated-Weather-Data-Pipeline-with-Apache-Airflow/actions/workflows/tests.yml/badge.svg)](https://github.com/bvffer/Automated-Weather-Data-Pipeline-with-Apache-Airflow/actions/workflows/tests.yml)

An Apache Airflow project that runs a weather ETL pipeline and generates a 7-day temperature forecast.

The DAG is named `weather_etl_pipeline` and runs four tasks in order:

1. `extract` - fetches weather data from an API. If the request fails, the run fails.
2. `clean` - merges, deduplicates, and normalizes weather records.
3. `analyze` - computes summary metrics (min/max/average/count).
4. `predict_week` - generates a 7-day forecast using a hybrid strategy.

## Project Structure

```text
.
|- config/
|- dags/
|  |- weather_dag.py      Schedule and order of the tasks
|  |- weather_etl/        The work of each task
|     |- extract.py       Reads the weather API
|     |- clean.py         Merges files, removes duplicates
|     |- analyze.py       Minimum, maximum, average
|     |- forecast.py      Next 7 days
|     |- settings.py      Environment values and folders
|- tests/
|- data/
|  |- raw/
|  |- processed/
|  |- analytics/
|- logs/
|- plugins/
|- docker-compose.yaml
|- requirements.txt
`- .env
```

## Requirements

- Docker Desktop (or Docker Engine + Docker Compose v2)
- At least 4 GB RAM allocated to Docker (recommended by Airflow)

## Quick Start

1. From the project root, initialize Airflow:

```bash
docker compose up airflow-init
```

2. Start all services in the background:

```bash
docker compose up -d
```

3. Open the Airflow UI:

```text
http://localhost:8080
```

4. Log in (unless changed in `.env`):

- Username: `airflow`
- Password: `airflow`

5. In the Airflow UI, enable `weather_etl_pipeline` and trigger it.

## Configuration (.env)

This project loads environment variables from `.env` through `docker-compose.yaml`.

Key variables used by the DAG:

- `WEATHER_API_KEY`: API key for live weather data.
- `WEATHER_PROVIDER`: `weatherapi` (default) or `openweathermap`.
- `WEATHER_QUERY`: City/location query (for WeatherAPI), for example `Cairo`.
- `WEATHER_LAT`: Latitude (used by OpenWeatherMap).
- `WEATHER_LON`: Longitude (used by OpenWeatherMap).
- `WEATHER_FORECAST_DAYS`: Number of forecast days to request from WeatherAPI (1-10).
- `WEATHER_USE_SAMPLE_DATA`: Set to `true` to run on generated data without an API key.
- `WEATHER_CLEAN_MAX_RAW_FILES`: Max number of recent raw files to merge during cleaning.

Airflow and compose variables:

- `AIRFLOW_UID`: Container user id mapping.
- `FERNET_KEY`: Required by Airflow.

## When Something Fails

- If `WEATHER_API_KEY` is missing or the API request fails, `extract` raises an error. Airflow retries it once after 5 minutes, then marks the run as failed. No data is made up.
- To try the pipeline without an API key, set `WEATHER_USE_SAMPLE_DATA=true`. Generated files are named `weather_raw_sample_*.json`, are never mixed with real readings, and the summary contains `"sample_data": true`.

## Outputs

Each DAG run writes artifacts to `data/`:

- Raw extracts: `data/raw/weather_raw_<provider>_*.json`
- Cleaned output: `data/processed/weather_processed_*.csv`
- Summary analytics: `data/analytics/weather_summary_*.json`
- 7-day forecast: `data/analytics/weather_forecast_7day_*.json`

## DAG Schedule

- DAG id: `weather_etl_pipeline`
- Schedule: `@daily`
- Catchup: `False`

You can also run it manually from CLI:

```bash
docker compose exec airflow-scheduler airflow dags trigger weather_etl_pipeline
```

## Helpful Commands

View running containers:

```bash
docker compose ps
```

Watch scheduler logs:

```bash
docker compose logs -f airflow-scheduler
```

Stop services:

```bash
docker compose down
```

Stop services and remove volumes (clean reset):

```bash
docker compose down -v
```

## Troubleshooting

- If services fail to start, run `docker compose logs` and check `.env` values.
- If Airflow UI is unreachable, verify port `8080` is not in use.
- If you do not see fresh output files, inspect task logs in `logs/` or Airflow UI.

## Tests

The tests replace Airflow with a small stand-in, so they run without installing it:

```bash
pip install pytest requests
pytest tests
```

## Security Note

Do not commit real API keys or secrets to a public repository. Keep sensitive values in local `.env` files or a secret manager.
