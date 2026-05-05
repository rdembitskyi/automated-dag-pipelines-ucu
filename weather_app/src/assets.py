from airflow.sdk import Asset


def raw_asset_for(city: str) -> Asset:
    """Per-city asset representing 'fresh raw weather data has landed'.

    Each city has its own URI so producer/consumer pairs are 1:1 by city
    — no need to pass per-run metadata through asset event extras. The
    consumer DAG knows its city from its factory closure.
    """
    return Asset(f"weather/raw/{city.lower()}")
