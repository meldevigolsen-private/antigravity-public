"""Local filesystem Parquet IO manager for dev and laptop test runs."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

from netezza_dq.io_managers.base import BaseParquetIOManager


class LocalParquetIOManager(BaseParquetIOManager):
    """Writes Parquet files atomically using temp file + ``os.replace``."""

    output_dir: str = "data/parquet"

    def _resolve(self, relpath: str) -> Path:
        return Path(self.output_dir) / Path(*relpath.split("/"))

    def _write_bytes(self, relpath: str, payload: bytes) -> str:
        target = self._resolve(relpath)
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=".pq_", suffix=".tmp")
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(payload)
            os.replace(tmp_name, target)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise
        return str(target.resolve())

    def _read_bytes(self, relpath: str) -> bytes | None:
        target = self._resolve(relpath)
        if not target.is_file():
            return None
        return target.read_bytes()
