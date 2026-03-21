from datetime import datetime

from weather_app.src.domain import Weather


def transform_weather(api_response: dict, city: str, country: str) -> Weather:
    if "current" in api_response:
        weather = api_response["current"]
    else:
        # timemachine api
        weather = api_response["data"][0]
    return Weather(
        city=city,
        country=country,
        temperature=weather["temp"],
        humidity=weather["humidity"],
        cloudiness=weather["clouds"],
        wind_speed=weather["wind_speed"],
        timestamp=datetime.fromtimestamp(weather["dt"]).isoformat(),
    )
