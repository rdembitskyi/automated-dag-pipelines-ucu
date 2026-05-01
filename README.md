# Weather DAG Pipeline

An Apache Airflow 3 DAG that fetches daily weather data from the OpenWeather API for multiple Ukrainian cities and stores it in PostgreSQL. Each city is processed independently inside its own TaskGroup, branches on a wind-speed threshold, and has retries + failure-reporting wired in.

## Project Structure

```
weather_app/
├── dags/
│   └── weather_dag.py              # DAG definition
├── src/
│   ├── config.py                   # Environment configuration
│   ├── domain.py                   # Weather dataclass
│   ├── api_client/
│   │   ├── geo_api.py              # Geocoding API client
│   │   └── weather_api.py          # OpenWeather API client
│   ├── data_transformation/
│   │   └── weather_transformation.py  # API response -> Weather mapping
│   └── storage/
│       ├── client.py               # PostgreSQL connection
│       └── queries.py              # SQL queries (create table, insert)
├── docker-compose.yml              # PostgreSQL setup
└── requirements.txt
```

## DAG Pipeline

After the shared `create_weather_table` task runs once, each city (Lviv, Kyiv, Kharkiv, Odesa, Zhmerynka) is processed in parallel inside its own TaskGroup:

```
                  ┌── city_<name> ─────────────────────────────────────────────┐
                  │                                                            │
                  │  fetch ─┬─→ transform → check_wind ─┬─→ insert (normal)    │
create_table ───► │         │                            └─→ alert + insert   │
                  │         └─→ report_fetch_failure   (one_failed)           │
                  └────────────────────────────────────────────────────────────┘
```

### Per-task behavior

- **`create_weather_table`** — DDL, runs once per DAG run, idempotent (`CREATE TABLE IF NOT EXISTS`).
- **`fetch_city_weather_task`** — geocodes the city via OWM Geo API, then calls One Call `timemachine` for the run's `logical_date`. Configured with `retries=2`, exponential backoff, and hash-based delay spread (Airflow's built-in jitter equivalent) so 5 cities don't retry simultaneously.
- **`transform_weather_task`** — maps the raw OWM response into the `Weather` dataclass and returns it as a dict.
- **`check_wind_alert`** — `@task.branch` that routes based on `wind_speed > WIND_ALERT_THRESHOLD_MS` (10 m/s):
  - normal path → `insert_weather_data_task`
  - alert path → `alert_and_load_weather_data` (logs the alert and inserts in one task)
- **`report_fetch_failure`** — `trigger_rule="one_failed"`; runs only when fetch fails after retries are exhausted, prints a per-city failure message. Skipped on success.

### Data flow

All inter-task data passes through Airflow **XComs** via the TaskFlow API — return values are auto-pushed to the metadata DB, and downstream tasks pull them through argument resolution at execution time. No module-level globals, no temp files, no shared in-memory state.

## Setup

### 1. Start PostgreSQL

```bash
cd weather_app
docker compose up -d
```

### 2. Install dependencies

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r weather_app/requirements.txt
```

### 3. Configure environment

Set the following environment variables (or in a `.env` file):

- `OPEN_WEATHER_API_KEY` - your OpenWeather API key
- `DB_HOST` - PostgreSQL host (default: `localhost`)
- `DB_NAME` - database name (default: `mydb`)
- `DB_USER` - database user (default: `postgres`)
- `DB_PASSWORD` - database password (default: `postgres`)
- `DB_PORT` - database port (default: `5432`)

### 4. Configure Airflow

Set the DAGs folder and Python path:

```bash
# In ~/airflow/airflow.cfg
# [core]
# dags_folder = /path/to/project/weather_app/dags

export PYTHONPATH="/path/to/project:$PYTHONPATH"
```

### 5. Run Airflow

```bash
airflow standalone
```

Open http://localhost:8080 and trigger `weather_dag`.

## Weather Data Collected

| Field       | Description              |
|-------------|--------------------------|
| city        | City name                |
| country     | Country code             |
| temperature | Temperature (metric)     |
| humidity    | Humidity (%)             |
| cloudiness  | Cloud cover (%)          |
| wind_speed  | Wind speed (m/s)         |
| timestamp   | Observation timestamp    |

## Historical Data

The fetch task uses the OWM One Call `timemachine` endpoint, keyed on the run's `logical_date`. The DAG ships with `catchup=False` and `schedule=None` (manual trigger only); flipping `catchup=True` and giving it a `schedule` would backfill historical days using the same endpoint without code changes.

## HW2 Rubric Mapping

| Requirement | Where in code |
|---|---|
| TaskGroup per city (extract → transform → load) | `with TaskGroup(group_id=f"city_{...}")` in `weather_dag.py` |
| XComs for fetch / transform / load (no shared state) | TaskFlow return values flowing through fetch → transform → branch → load |
| Branch on metric (wind speed threshold) | `check_wind_alert` (`@task.branch`) routes on `wind_speed > 10 m/s` to either `insert_weather_data_task` or `alert_and_load_weather_data` |
| Retry logic + error handling | `retries=2` + `retry_exponential_backoff=True` on `fetch_city_weather_task`; visible failure handler `report_fetch_failure` with `trigger_rule="one_failed"` |
| Celery executor + Flower screenshot | not implemented in this submission |
