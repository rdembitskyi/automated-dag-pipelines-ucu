from airflow.sdk import dag, task
from pendulum import datetime, instance

from weather_app.src.api_client.geo_api import get_coords_for_city
from weather_app.src.api_client.weather_api import (
    get_weather_by_coordinates_on_date,
)
from weather_app.src.data_transformation.weather_transformation import transform_weather
from weather_app.src.storage.queries import create_weather_table, insert_weather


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

    @task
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

    @task
    def insert_weather_data_task(weather):
        insert_weather(weather)

    cities = [
        {"city": "Lviv", "country_code": "UA"},
        {"city": "Kyiv", "country_code": "UA"},
        {"city": "Kharkiv", "country_code": "UA"},
        {"city": "Odesa", "country_code": "UA"},
        {"city": "Zhmerynka", "country_code": "UA"},
    ]

    setup_db = create_weather_table_task()

    for c in cities:
        fetch_data_from_api = fetch_city_weather_task(
            city=c["city"], country_code=c["country_code"]
        )
        transform_data = transform_weather_task(
            weather_data=fetch_data_from_api,
            city=c["city"],
            country_code=c["country_code"],
        )
        (
            setup_db
            >> fetch_data_from_api
            >> transform_data
            >> insert_weather_data_task(transform_data)
        )


weather_dag()
