from weather_app.src.domain import Weather
from weather_app.src.storage.client import get_db_connection


CREATE_WEATHER_TABLE = """
CREATE TABLE IF NOT EXISTS weather (
    city VARCHAR(255) NOT NULL,
    country VARCHAR(255) NOT NULL,
    temperature FLOAT,
    humidity FLOAT,
    cloudiness FLOAT,
    wind_speed FLOAT,
    timestamp TIMESTAMP NOT NULL
);
"""


INSERT_WEATHER = """
INSERT INTO weather (city, country, temperature, humidity, cloudiness, wind_speed, timestamp)
VALUES (%s, %s, %s, %s, %s, %s, %s);
"""


def create_weather_table():
    conn = get_db_connection()
    with conn:
        conn.execute(CREATE_WEATHER_TABLE)
    conn.close()


def insert_weather(weather_dict: dict):
    conn = get_db_connection()
    weather = Weather(**weather_dict)
    with conn:
        conn.execute(
            INSERT_WEATHER,
            (
                weather.city,
                weather.country,
                weather.temperature,
                weather.humidity,
                weather.cloudiness,
                weather.wind_speed,
                weather.timestamp,
            ),
        )
    conn.close()
