import requests

from weather_app.src.config import get_open_weather_api_key


def get_weather_by_coordinates(latitude, longitude):
    api_key = get_open_weather_api_key()
    raw_response = requests.get(
        f"https://api.openweathermap.org/data/3.0/onecall?lat={latitude}&lon={longitude}&appid={api_key}&units=metric"
    )
    return raw_response.json()


def get_weather_by_coordinates_on_date(latitude, longitude, dt):
    api_key = get_open_weather_api_key()
    raw_response = requests.get(
        f"https://api.openweathermap.org/data/3.0/onecall/timemachine?lat={latitude}&lon={longitude}&dt={dt}&appid={api_key}&units=metric"
    )
    print(3333, raw_response.json())
    return raw_response.json()
