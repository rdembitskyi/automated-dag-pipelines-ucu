from pathlib import Path

from weather_app.src.config_loader import load_config
from weather_app.src.storage.file_storage import FileStorage, LocalStorage


def get_file_storage() -> FileStorage:
    """Build the FileStorage backend from config.

    Currently always returns LocalStorage. To add S3 later, read a
    `storage_backend: s3` flag from config and dispatch on it here.
    Callers (DAGs, tasks) only see the FileStorage interface.
    """
    config = load_config()
    root = Path(config["defaults"]["storage_root"]).expanduser()
    return LocalStorage(root)
