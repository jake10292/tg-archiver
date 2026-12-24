"""In-memory OS network traffic sampler, per-job rolling speed tracker, and live file activity inspector."""

from __future__ import annotations

import asyncio
import os
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any, Awaitable, Callable

VIRTUAL_IFACE_EXACT = {"lo"}
VIRTUAL_IFACE_PREFIXES = ("docker", "veth", "br-", "virbr", "tun", "wg")


def is_virtual_interface(iface: str) -> bool:
    """Return True for loopback, container bridge, veth, and tunnel interfaces."""
    name = (iface or "").strip().lower()
    if not name or name in VIRTUAL_IFACE_EXACT:
        return True
    return name.startswith(VIRTUAL_IFACE_PREFIXES)


def parse_proc_net_dev_text(text: str) -> dict[str, tuple[int, int]]:
    """Parse `/proc/net/dev` text into `{iface: (rx_bytes, tx_bytes)}`."""
    counters: dict[str, tuple[int, int]] = {}
    for line in (text or "").splitlines():
        if ":" not in line:
            continue
        iface_part, rest = line.split(":", 1)
        iface = iface_part.strip()
        if not iface:
            continue
        fields = rest.split()
        if len(fields) < 9:
            continue
        try:
            rx_bytes = int(fields[0])
            tx_bytes = int(fields[8])
        except (TypeError, ValueError):
            continue
        counters[iface] = (max(0, rx_bytes), max(0, tx_bytes))
    return counters


def detect_primary_interface_from_text(
    route_text: str,
    *,
    dev_ifaces: set[str] | None = None,
) -> tuple[str | None, str]:
    """Select primary default-route interface from `/proc/net/route`, avoiding virtual bridges."""
    candidates: list[tuple[int, str]] = []
    for raw_line in (route_text or "").splitlines()[1:]:
        parts = raw_line.split()
        if len(parts) < 8:
            continue
        iface = parts[0].strip()
        dest = parts[1].strip()
        flags_raw = parts[3].strip()
        if dest != "00000000":
            continue
        try:
            flags_val = int(flags_raw, 16)
        except ValueError:
            continue
        # Require RTF_UP (0x1) | RTF_GATEWAY (0x2)
        if (flags_val & 0x3) != 0x3:
            continue
        if is_virtual_interface(iface):
            continue
        if dev_ifaces is not None and iface not in dev_ifaces:
            continue
        try:
            metric = int(parts[6])
        except (ValueError, IndexError):
            metric = 0
        candidates.append((metric, iface))

    if candidates:
        candidates.sort(key=lambda item: (item[0], item[1]))
        return candidates[0][1], "default_route"

    if dev_ifaces:
        physical = sorted(iface for iface in dev_ifaces if not is_virtual_interface(iface))
        if len(physical) == 1:
            return physical[0], "fallback"
        if len(physical) > 1:
            return "all_physical", "fallback"

    return None, "unavailable"


def detect_primary_interface(
    route_path: str | Path = "/proc/net/route",
    dev_path: str | Path = "/proc/net/dev",
) -> tuple[str | None, str]:
    """Inspect host `/proc/net/route` and `/proc/net/dev` to identify primary network interface."""
    try:
        route_text = Path(route_path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        route_text = ""
    try:
        dev_text = Path(dev_path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        dev_text = ""
    dev_counters = parse_proc_net_dev_text(dev_text)
    return detect_primary_interface_from_text(route_text, dev_ifaces=set(dev_counters))


class NetworkTrafficSampler:
    """In-memory 1s kernel network RX/TX sampler backed by a 60-point ring buffer."""

    def __init__(
        self,
        *,
        interval_sec: float = 1.0,
        history_len: int = 60,
        route_path: str | Path = "/proc/net/route",
        dev_path: str | Path = "/proc/net/dev",
        route_reader: Callable[[], str] | None = None,
        dev_reader: Callable[[], str] | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self.interval_sec = max(0.2, float(interval_sec))
        self._history: deque[dict[str, Any]] = deque(maxlen=max(1, int(history_len)))
        self._route_path = Path(route_path)
        self._dev_path = Path(dev_path)
        self._route_reader = route_reader
        self._dev_reader = dev_reader
        self._clock = clock
        self._wall_clock = wall_clock

        self._prev_rx: int | None = None
        self._prev_tx: int | None = None
        self._prev_mono: float | None = None
        self._iface: str | None = None
        self._mode: str = "unavailable"
        self._task: asyncio.Task[None] | None = None
        self._stopping = False

    def _read_route_text(self) -> str:
        if self._route_reader is not None:
            return self._route_reader() or ""
        try:
            return self._route_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""

    def _read_dev_text(self) -> str:
        if self._dev_reader is not None:
            return self._dev_reader() or ""
        try:
            return self._dev_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""

    def sample_once(self) -> dict[str, Any]:
        """Take one delta sample from `/proc/net/dev`, append to the 60s ring buffer, and return it."""
        now_mono = float(self._clock())
        now_wall = float(self._wall_clock())
        dev_counters = parse_proc_net_dev_text(self._read_dev_text())
        iface, mode = detect_primary_interface_from_text(
            self._read_route_text(),
            dev_ifaces=set(dev_counters),
        )

        rx_total = 0
        tx_total = 0
        if iface and iface in dev_counters:
            rx_total, tx_total = dev_counters[iface]
        elif iface == "all_physical":
            for name, (r_b, t_b) in dev_counters.items():
                if not is_virtual_interface(name):
                    rx_total += r_b
                    tx_total += t_b

        if self._prev_mono is None or self._prev_iface_changed(iface):
            rx_mb_s = 0.0
            tx_mb_s = 0.0
        else:
            dt = now_mono - self._prev_mono
            if dt >= 0.05:
                rx_delta = max(0, rx_total - int(self._prev_rx or 0))
                tx_delta = max(0, tx_total - int(self._prev_tx or 0))
                rx_mb_s = round((rx_delta / dt) / (1024 * 1024), 3)
                tx_mb_s = round((tx_delta / dt) / (1024 * 1024), 3)
            else:
                rx_mb_s = 0.0
                tx_mb_s = 0.0

        self._iface = iface
        self._mode = mode
        self._prev_rx = rx_total
        self._prev_tx = tx_total
        self._prev_mono = now_mono

        point = {
            "rx_mb_s": rx_mb_s,
            "tx_mb_s": tx_mb_s,
            "iface": iface or "",
            "timestamp": round(now_wall, 3),
        }
        self._history.append(point)
        return point

    def _prev_iface_changed(self, new_iface: str | None) -> bool:
        return (self._iface or None) != (new_iface or None)

    def snapshot(self) -> dict[str, Any]:
        """Return latest point, 60s history slice, and detected interface metadata."""
        if not self._history:
            latest = {
                "rx_mb_s": 0.0,
                "tx_mb_s": 0.0,
                "iface": self._iface or "",
                "timestamp": round(float(self._wall_clock()), 3),
            }
        else:
            latest = dict(self._history[-1])
        return {
            "latest": latest,
            "history": list(self._history),
            "iface": self._iface or "",
            "mode": self._mode,
        }

    async def start(
        self,
        *,
        on_sample: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stopping = False
        if not self._history:
            self.sample_once()

        async def _loop() -> None:
            try:
                while not self._stopping:
                    await asyncio.sleep(self.interval_sec)
                    if self._stopping:
                        break
                    sample = self.sample_once()
                    if on_sample is not None:
                        try:
                            await on_sample(sample)
                        except Exception:
                            pass
            except asyncio.CancelledError:
                pass

        self._task = asyncio.create_task(_loop())

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None


class RollingRateTracker:
    """Thread/async-safe 4s sliding window tracker for per-job byte throughput and heartbeat."""

    def __init__(
        self,
        *,
        window_sec: float = 4.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.window_sec = max(1.0, float(window_sec))
        self._clock = clock
        self._samples: deque[tuple[float, int]] = deque()
        self._sample_phase = ""
        self._cum_by_key: dict[str, int] = {}
        self._first_active_ts: float | None = None
        self._last_byte_ts: float = 0.0
        self.last_activity_ts: float = float(clock())
        self.phase: str = "starting"
        self.current_file: str = ""
        self.expected_wait_sec: float = 0.0

    def _prune(self, now: float) -> None:
        cutoff = now - self.window_sec
        while self._samples and self._samples[0][0] < cutoff:
            self._samples.popleft()
        if not self._samples:
            self._first_active_ts = None

    def touch_activity(
        self,
        *,
        phase: str = "",
        file_name: str = "",
        expected_wait_sec: float | None = None,
        now: float | None = None,
    ) -> None:
        ts = self._clock() if now is None else float(now)
        self.last_activity_ts = ts
        if phase:
            self.phase = str(phase).strip()
        if file_name:
            self.current_file = str(file_name).strip()
        if expected_wait_sec is not None:
            self.expected_wait_sec = max(0.0, float(expected_wait_sec))

    def record_delta(
        self,
        delta_bytes: int,
        *,
        phase: str = "",
        file_name: str = "",
        now: float | None = None,
    ) -> None:
        ts = self._clock() if now is None else float(now)
        self.last_activity_ts = ts
        if phase:
            self.phase = str(phase).strip()
        if file_name:
            self.current_file = str(file_name).strip()
        self.expected_wait_sec = 0.0

        self._prune(ts)
        if delta_bytes > 0:
            # Discard the previous phase's bytes when a new transfer begins.
            if self.phase != self._sample_phase:
                self._samples.clear()
                self._first_active_ts = None
                self._sample_phase = self.phase
            if self._first_active_ts is None or (ts - self._last_byte_ts) > self.window_sec:
                self._first_active_ts = ts
            self._samples.append((ts, int(delta_bytes)))
            self._last_byte_ts = ts

    def record_cumulative(
        self,
        transfer_key: str,
        total_bytes: int,
        *,
        phase: str = "",
        file_name: str = "",
        now: float | None = None,
    ) -> None:
        cur = max(0, int(total_bytes or 0))
        prev = self._cum_by_key.get(transfer_key)
        if prev is None:
            delta = cur
        elif cur < prev:
            # Transfer restarted from 0 for this key
            delta = cur
        else:
            delta = cur - prev
        self._cum_by_key[transfer_key] = cur
        if len(self._cum_by_key) > 512:
            oldest_key = next(iter(self._cum_by_key))
            if oldest_key != transfer_key:
                self._cum_by_key.pop(oldest_key, None)
        self.record_delta(delta, phase=phase, file_name=file_name, now=now)

    def get_rate_mb_s(self, now: float | None = None) -> float:
        ts = self._clock() if now is None else float(now)
        self._prune(ts)
        if not self._samples or self._sample_phase != self.phase:
            return 0.0
        total_bytes = sum(b for _, b in self._samples)
        if total_bytes <= 0:
            return 0.0
        first_ts = self._first_active_ts if self._first_active_ts is not None else self._samples[0][0]
        span = ts - first_ts
        denom = self.window_sec if span >= self.window_sec else max(0.5, span)
        return round((total_bytes / denom) / (1024 * 1024), 2)

    def snapshot(
        self,
        *,
        status: str = "running",
        now: float | None = None,
    ) -> dict[str, Any]:
        ts = self._clock() if now is None else float(now)
        age_sec = max(0, int(round(ts - self.last_activity_ts)))
        if status != "running":
            return {
                "live_mb_s": 0.0,
                "live_phase": "paused" if status in {"paused", "paused_for_restart"} else status,
                "live_file": self.current_file,
                "last_activity_age_sec": age_sec,
                "stall_state": "idle",
            }

        phase = self.phase or "idle"
        rate_mb_s = self.get_rate_mb_s(now=ts)
        if phase in {"waiting_flood", "quota_wait", "waiting_disk"}:
            if self.expected_wait_sec > 0 and age_sec > (self.expected_wait_sec + 60):
                stall_state = "stalled"
            else:
                stall_state = "quiet"
        elif age_sec <= 15:
            stall_state = "active"
        elif age_sec <= 60:
            stall_state = "quiet"
        else:
            stall_state = "stalled"

        return {
            "live_mb_s": rate_mb_s,
            "live_phase": phase,
            "live_file": self.current_file,
            "last_activity_age_sec": age_sec,
            "stall_state": stall_state,
        }


class JobFileActivityInspector:
    """In-memory per-job filesystem activity scanner tracking recent writes and growth rate."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self._clock = clock
        self._wall_clock = wall_clock
        self._lock = threading.Lock()
        self._prev_scans: dict[int, tuple[float, dict[str, int]]] = {}

    def clear_job(self, job_id: int) -> None:
        with self._lock:
            self._prev_scans.pop(int(job_id), None)

    def scan_job(
        self,
        job_id: int,
        areas: list[tuple[str, Path]],
        *,
        limit: int = 20,
    ) -> dict[str, Any]:
        """Scan `areas` safely without failing on concurrent deletes, returning top N newest files."""
        jid = int(job_id)
        cap = max(1, min(50, int(limit or 20)))
        now_mono = float(self._clock())
        now_wall = float(self._wall_clock())

        total_files = 0
        total_bytes = 0
        max_mtime: float | None = None
        current_sizes: dict[str, int] = {}
        entries: list[tuple[int, str, str, int, float]] = []

        def _walk_area(area_label: str, root: Path) -> None:
            nonlocal total_files, total_bytes, max_mtime
            if not root:
                return
            stack: list[Path] = [root]
            while stack:
                cur_dir = stack.pop()
                try:
                    with os.scandir(cur_dir) as it:
                        for entry in it:
                            try:
                                if entry.is_dir(follow_symlinks=False):
                                    stack.append(Path(entry.path))
                                    continue
                                if not entry.is_file(follow_symlinks=False):
                                    continue
                                st = entry.stat(follow_symlinks=False)
                            except (FileNotFoundError, NotADirectoryError, PermissionError, OSError):
                                continue
                            sz = int(st.st_size)
                            mtime_ns = int(st.st_mtime_ns)
                            mtime_ep = float(st.st_mtime)
                            try:
                                rel_path = Path(entry.path).relative_to(root).as_posix()
                            except ValueError:
                                rel_path = entry.name
                            key = f"{area_label}:{rel_path}"
                            current_sizes[key] = sz
                            total_files += 1
                            total_bytes += sz
                            if max_mtime is None or mtime_ep > max_mtime:
                                max_mtime = mtime_ep
                            entries.append((mtime_ns, area_label, rel_path, sz, mtime_ep))
                except (FileNotFoundError, NotADirectoryError, PermissionError, OSError):
                    continue

        for area_label, root_path in areas:
            _walk_area(str(area_label), root_path)

        with self._lock:
            prev_entry = self._prev_scans.get(jid)
            self._prev_scans[jid] = (now_mono, current_sizes)

        prev_sizes: dict[str, int] = {}
        dt = 0.0
        if prev_entry is not None:
            prev_mono, prev_map = prev_entry
            dt = now_mono - prev_mono
            if 0.05 <= dt <= 60.0:
                prev_sizes = prev_map
            else:
                dt = 0.0

        entries.sort(key=lambda item: (-item[0], item[2]))
        files_out: list[dict[str, Any]] = []
        for _mtime_ns, area_label, rel_path, sz, mtime_ep in entries[:cap]:
            key = f"{area_label}:{rel_path}"
            delta_mb_s = 0.0
            is_growing = False
            if dt > 0.0 and key in prev_sizes:
                diff = sz - prev_sizes[key]
                if diff > 0:
                    delta_mb_s = round((diff / dt) / (1024 * 1024), 3)
                    is_growing = True
            age_sec = max(0.0, round(now_wall - mtime_ep, 1))
            files_out.append(
                {
                    "area": area_label,
                    "rel_path": rel_path,
                    "size_bytes": sz,
                    "mtime_epoch": round(mtime_ep, 3),
                    "age_sec": age_sec,
                    "delta_mb_s": delta_mb_s,
                    "is_growing": is_growing,
                }
            )

        last_fs_age = max(0.0, round(now_wall - max_mtime, 1)) if max_mtime is not None else None
        return {
            "job_id": jid,
            "files": files_out,
            "total_files": total_files,
            "total_bytes": total_bytes,
            "last_fs_activity_age_sec": last_fs_age,
            "scanned_at": round(now_wall, 3),
        }
