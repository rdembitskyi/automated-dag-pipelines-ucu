from pathlib import Path

import yaml


_CONFIG_PATH = Path(__file__).resolve().parent.parent / "config" / "cities.yaml"


def load_config() -> dict:
    with Path(_CONFIG_PATH).open() as f:
        return yaml.safe_load(f)
