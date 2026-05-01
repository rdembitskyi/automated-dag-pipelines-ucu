from datetime import timedelta

from airflow.sdk import TaskGroup, dag, task
from pendulum import datetime, instance

from weather_app.src.api_client.geo_api import get_coords_for_city
from weather_app.src.api_client.weather_api import (
    get_weather_by_coordinates_on_date,
)
from weather_app.src.data_transformation.weather_transformation import transform_weather
from weather_app.src.storage.queries import create_weather_table, insert_weather


WIND_ALERT_THRESHOLD_MS = 10.0


@dag(
    dag_id="weather_dag",
    start_date=datetime(2026, 3, 21),
    schedule=None,
    catchup=False,
    tags=["weather"],
)
def weather_dag():

    @task
    def create_weather_table_task():
        create_weather_table()

    @task(
        retries=2,
        retry_delay=timedelta(seconds=10),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=2),
    )
    def fetch_city_weather_task(city: str, country_code: str, **context):
        logical_date = context["logical_date"]
        cords = get_coords_for_city(city=city, country_code=country_code)

        today = instance(logical_date).start_of("day")
        dt = int(today.timestamp())
        return get_weather_by_coordinates_on_date(
            latitude=cords.lat, longitude=cords.lon, dt=dt
        )

    @task
    def transform_weather_task(weather_data: dict, city: str, country_code: str):
        return transform_weather(
            api_response=weather_data, city=city, country=country_code
        ).to_dict()

    @task.branch
    def check_wind_alert(weather: dict, normal_task_id: str, alert_task_id: str):
        if weather["wind_speed"] > WIND_ALERT_THRESHOLD_MS:
            return alert_task_id
        return normal_task_id

    @task
    def insert_weather_data_task(weather):
        insert_weather(weather)

    @task
    def alert_and_load_weather_data(weather: dict):
        insert_weather(weather)

    @task(trigger_rule="one_failed")
    def report_fetch_failure(city: str, country_code: str, **context):
        context["ti"]

    cities = [
        {"city": "Lviv", "country_code": "UA"},
        {"city": "Kyiv", "country_code": "UA"},
        {"city": "Kharkiv", "country_code": "UA"},
        {"city": "Odesa", "country_code": "UA"},
        {"city": "Zhmerynka", "country_code": "UA"},
    ]

    setup_db = create_weather_table_task()

    for c in cities:
        with TaskGroup(group_id=f"city_{c['city'].lower()}") as city_tg:
            fetched_data_from_api = fetch_city_weather_task(
                city=c["city"], country_code=c["country_code"]
            )
            transform_data = transform_weather_task(
                weather_data=fetched_data_from_api,
                city=c["city"],
                country_code=c["country_code"],
            )

            normal_load = insert_weather_data_task(transform_data)
            alert_path = alert_and_load_weather_data(transform_data)

            branch = check_wind_alert(
                weather=transform_data,
                normal_task_id=normal_load.operator.task_id,
                alert_task_id=alert_path.operator.task_id,
            )

            branch >> [normal_load, alert_path]

            fetched_data_from_api >> report_fetch_failure(
                city=c["city"], country_code=c["country_code"]
            )

        setup_db >> city_tg


weather_dag()
