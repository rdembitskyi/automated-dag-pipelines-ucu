# Weather DAG Pipeline

An Apache Airflow DAG that fetches weather data from the OpenWeather API for multiple Ukrainian cities and stores it in a PostgreSQL database.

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

For each city (Lviv, Kyiv, Kharkiv, Odesa, Zhmerynka):

```
create_weather_table >> fetch_weather >> transform_weather >> insert_weather
```

All cities run in parallel after the table is created.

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

The DAG supports historical data fetching via the OpenWeather History API when `catchup=True`. For past dates, it uses the timemachine endpoint. 
