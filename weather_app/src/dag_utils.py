from datetime import datetime, timezone


def resolve_run_date(context: dict) -> str:
    """Return the run's date partition (YYYY-MM-DD).

    Airflow 3 asset-triggered runs are sparse on date fields — `ds`,
    `data_interval_start`, and `logical_date` can all be None. Try
    every plausible source in order, fall back to wall-clock UTC.
    """
    ds = context.get("ds")
    if ds:
        return ds

    candidates = [
        context.get("data_interval_start"),
        context.get("logical_date"),
        getattr(context.get("dag_run"), "run_after", None),
    ]
    for events in (context.get("triggering_asset_events") or {}).values():
        if events:
            candidates.append(events[-1].timestamp)
            break

    for c in candidates:
        if c is not None:
            return c.strftime("%Y-%m-%d")

    return datetime.now(timezone.utc).strftime("%Y-%m-%d")