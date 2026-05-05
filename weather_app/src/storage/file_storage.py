from abc import ABC, abstractmethod
import json
from pathlib import Path
import shutil


class FileStorage(ABC):
    """Byte-store interface for pipeline artifacts.
    Implementations: LocalStorage for local dev, S3Storage for production.

    Subclasses implement the byte-level primitives (read/put/exists/list/put_file).
    JSON convenience methods are layered on top here so every backend gets them
    for free without re-implementing serialization.
    """

    @abstractmethod
    def read(self, key: str) -> bytes: ...

    @abstractmethod
    def put(self, key: str, data: bytes) -> None:
        """Write bytes already in memory to `key`."""
        ...

    @abstractmethod
    def put_file(self, key: str, file_path: str) -> None:
        """Stream a file on disk to `key` without loading it into Python heap.
        Use for large artifacts; for small JSON blobs `put` is fine.
        """
        ...

    @abstractmethod
    def exists(self, key: str) -> bool: ...

    @abstractmethod
    def list_keys(self, prefix: str) -> list[str]: ...

    def read_json(self, key: str) -> dict:
        return json.loads(self.read(key).decode())

    def put_json(self, key: str, data) -> None:
        self.put(key, json.dumps(data, default=str, indent=2).encode())


class LocalStorage(FileStorage):
    """Local filesystem implementation."""

    def __init__(self, root: Path):
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        return self._root / key

    def read(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def put(self, key: str, data: bytes) -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def put_file(self, key: str, file_path: str) -> None:
        target = self._path(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(file_path, target)

    def exists(self, key: str) -> bool:
        return self._path(key).is_file()

    def list_keys(self, prefix: str) -> list[str]:
        base = self._path(prefix)
        # prefix may point at a directory or be a partial key inside one
        if base.is_dir():
            return [
                str(p.relative_to(self._root)) for p in base.rglob("*") if p.is_file()
            ]
        parent = base.parent
        if not parent.is_dir():
            return []
        stem = base.name
        return [
            str(p.relative_to(self._root))
            for p in parent.rglob("*")
            if p.is_file() and p.name.startswith(stem)
        ]
