from dataclasses import dataclass

import requests

from weather_app.src.config import get_open_weather_api_key


@dataclass
class Coordinates:
    lat: float
    lon: float


def get_coords_for_city(city: str, country_code: str) -> Coordinates:
    api_key = get_open_weather_api_key()
    raw_data = requests.get(
        f"http://api.openweathermap.org/geo/1.0/direct?q={city}, {country_code}&limit=1&appid={api_key}"
    )
    data = raw_data.json()[0]
    return Coordinates(data["lat"], data["lon"])
