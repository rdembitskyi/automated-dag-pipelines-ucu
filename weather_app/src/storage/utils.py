def stage_key(stage: str, city: str, ds: str) -> str:
    """Build a stage-partitioned key for an artifact.

    Layout: {stage}/{city}/{ds}.json
    Example: "raw/lviv/2026-05-04.json"

    The key is independent of any FileStorage backend — it works equally
    against LocalStorage roots, S3 prefixes, etc.
    """
    return f"{stage}/{city.lower()}/{ds}.json"
