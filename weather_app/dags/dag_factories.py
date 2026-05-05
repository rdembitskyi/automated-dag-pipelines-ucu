from datetime import timedelta

from airflow.sdk import Param, dag, task
from pendulum import datetime, instance

from weather_app.src.api_client.geo_api import get_coords_for_city
from weather_app.src.api_client.weather_api import (
    get_weather_by_coordinates_on_date,
)
from weather_app.src.assets import raw_asset_for
from weather_app.src.config_loader import load_config
from weather_app.src.dag_utils import resolve_run_date
from weather_app.src.data_quality import validate_weather
from weather_app.src.data_transformation.weather_transformation import transform_weather
from weather_app.src.storage.factory import get_file_storage
from weather_app.src.storage.queries import create_weather_table, insert_weather
from weather_app.src.storage.utils import stage_key


_DEFAULTS = load_config()["defaults"]
file_storage = get_file_storage()


def make_ingestion_dag(city: str, country_code: str):
    """Factory: build a per-city ingestion DAG.

    Fetches raw weather, stores raw JSON to FileStorage, and emits the
    per-city raw asset event so the matching processing DAG auto-runs.
    """
    asset = raw_asset_for(city)

    @dag(
        dag_id=f"weather_ingestion_{city.lower()}",
        start_date=datetime(2026, 3, 21),
        schedule=None,
        catchup=False,
        tags=["weather", "ingestion", city.lower()],
    )
    def _ingestion():

        @task(
            retries=_DEFAULTS["fetch_retries"],
            retry_delay=timedelta(seconds=10),
            retry_exponential_backoff=True,
            max_retry_delay=timedelta(minutes=2),
            outlets=[asset],
        )
        def fetch_and_store_raw(**context) -> str:
            ds = resolve_run_date(context)
            key = stage_key("raw", city, ds)
            if file_storage.exists(key):
                return key

            cords = get_coords_for_city(city=city, country_code=country_code)
            today = instance(context["logical_date"]).start_of("day")
            dt = int(today.timestamp())
            raw = get_weather_by_coordinates_on_date(
                latitude=cords.lat, longitude=cords.lon, dt=dt
            )
            file_storage.put_json(key, raw)
            return key

        fetch_and_store_raw()

    return _ingestion()


def make_processing_dag(city: str, country_code: str):
    """Factory: build a per-city processing DAG.

    Schedules on the per-city raw asset — auto-runs when ingestion
    emits its outlet. City/country_code come from the factory closure,
    ds from run context.
    """
    asset = raw_asset_for(city)

    @dag(
        dag_id=f"weather_processing_{city.lower()}",
        start_date=datetime(2026, 3, 21),
        schedule=[asset],
        catchup=False,
        tags=["weather", "processing", city.lower()],
        params={
            "wind_alert_threshold_ms": Param(
                default=_DEFAULTS["wind_alert_threshold_ms"],
                type="number",
                title="Wind alert threshold (m/s)",
            ),
            "dq_rules": Param(
                default=_DEFAULTS["dq_rules"],
                type="object",
                title="Data quality range rules",
                description="Per-field [min, max] ranges; failure marks the run failed",
            ),
        },
    )
    def _processing():

        @task
        def setup_db():
            create_weather_table()

        @task
        def transform_to_storage(**context) -> str:
            ds = resolve_run_date(context)
            transformed = stage_key("transformed", city, ds)
            if file_storage.exists(transformed):
                return transformed

            raw = file_storage.read_json(stage_key("raw", city, ds))
            weather = transform_weather(
                api_response=raw, city=city, country=country_code
            ).to_dict()
            file_storage.put_json(transformed, weather)
            return transformed

        @task
        def dq_check(transformed_key: str, **context) -> str:
            """Validate transformed record; on success copy it to clean/."""
            ds = resolve_run_date(context)
            clean = stage_key("clean", city, ds)
            if file_storage.exists(clean):
                return clean

            weather = file_storage.read_json(transformed_key)
            validate_weather(weather, rules=context["params"].get("dq_rules"))
            file_storage.put_json(clean, weather)
            return clean

        @task.branch
        def check_wind_alert(
            clean_key: str,
            normal_task_id: str,
            alert_task_id: str,
            **context,
        ):
            conf = context["dag_run"].conf or {}
            threshold = (
                conf.get("wind_alert_threshold_ms")
                or context["params"]["wind_alert_threshold_ms"]
            )
            weather = file_storage.read_json(clean_key)
            if weather["wind_speed"] > threshold:
                return alert_task_id
            return normal_task_id

        @task
        def load_normal(clean_key: str):
            insert_weather(file_storage.read_json(clean_key))

        @task
        def alert_and_load(clean_key: str):
            insert_weather(file_storage.read_json(clean_key))

        db = setup_db()
        transformed = transform_to_storage()
        clean = dq_check(transformed)
        normal = load_normal(clean)
        alert = alert_and_load(clean)
        branch = check_wind_alert(
            clean_key=clean,
            normal_task_id=normal.operator.task_id,
            alert_task_id=alert.operator.task_id,
        )

        db >> transformed
        branch >> [normal, alert]

    return _processing()
