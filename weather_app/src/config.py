import os

from dotenv import load_dotenv


load_dotenv()


def get_open_weather_api_key():
    return os.environ["OPEN_WEATHER_API_KEY"]
