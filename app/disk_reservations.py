"""Outstanding writes shared by both lanes and File Drop in the single app process."""

from __future__ import annotations

import shutil
import threading
import time
from contextlib import AbstractContextManager
from pathlib import Path
from typing import Callable
from weakref import WeakSet

from app.config import Settings
from app.job_control import check_disk_headroom

_lock = threading.Lock()
_claims: WeakSet[DiskReservation] = WeakSet()


class DiskReservation(AbstractContextManager):
    """Reserve only bytes still to be written. Never hold the lock across awaits."""

    def __init__(self, settings: Settings, reader: Callable[[Path], float] | None = None):
        self.root = settings.base_dir
        self.device = self.root.stat().st_dev
        self.minimum = settings.disk_guard_min_free_gb
        self.reader = reader
        self.remaining = 0
        self.expires = float("inf")

    def resize(self, required: int, *, idle_timeout: float | None = None) -> None:
        required = max(0, int(required))
        with _lock:
            now = time.monotonic()
            others = sum(c.remaining for c in _claims if c is not self
                         and c.device == self.device and c.expires > now)
            free = self.reader(self.root) if self.reader else shutil.disk_usage(self.root).free / 1024**3
            check_disk_headroom(free, self.minimum, others + required)
            self.remaining = required
            self.expires = now + idle_timeout if idle_timeout is not None else float("inf")
            _claims.add(self)

    def consume(self, written: int) -> None:
        with _lock:
            self.remaining = max(0, self.remaining - max(0, written))

    def close(self) -> None:
        with _lock:
            _claims.discard(self)
            self.remaining = 0

    def __exit__(self, *args):
        self.close()
