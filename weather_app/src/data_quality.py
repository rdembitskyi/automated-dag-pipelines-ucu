from datetime import UTC, datetime, timedelta

from airflow.exceptions import AirflowFailException

from weather_app.src.config_loader import load_config


# Default rules sourced from cities.yaml so the rules can change without
# a code edit. Shape: {field: [min, max]}. Callers can override per run
# by passing their own dict (e.g. from a DAG Param).
DEFAULT_RULES: dict[str, list[float]] = load_config()["defaults"]["dq_rules"]


def validate_weather(
    weather: dict,
    rules: dict[str, list[float]] | None = None,
) -> None:
    """Raise AirflowFailException if the record is implausible.

    `rules` shape: {field: [min, max]}. If None, falls back to
    DEFAULT_RULES (loaded from YAML at module-import time).

    Use AirflowFailException (not a plain ValueError) so Airflow marks the
    task failed *immediately* without consuming retries — DQ violations
    are deterministic, not transient.
    """
    failures: list[str] = []
    rules = rules or DEFAULT_RULES

    for field, bounds in rules.items():
        lo, hi = float(bounds[0]), float(bounds[1])
        val = weather.get(field)
        if val is None:
            failures.append(f"{field} missing")
            continue
        if not (lo <= val <= hi):
            failures.append(f"{field}={val} outside [{lo}, {hi}]")

    ts = weather.get("timestamp")
    if not ts:
        failures.append("timestamp missing")
    else:
        try:
            parsed = datetime.fromisoformat(ts)
        except ValueError:
            failures.append(f"timestamp={ts!r} not ISO 8601")
        else:
            # Naive timestamps from transform_weather assume UTC.
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            now = datetime.now(UTC)
            if parsed > now + timedelta(hours=1):
                failures.append(f"timestamp={ts} is in the future")

    if failures:
        ident = f"{weather.get('city')},{weather.get('country')}"
        raise AirflowFailException(
            f"DQ check failed for {ident}: " + "; ".join(failures)
        )
