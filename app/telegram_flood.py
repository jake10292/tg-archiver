"""Keep managed Telegram downloads open while retrying a throttled file offset."""
import asyncio
import time
import weakref
from contextlib import contextmanager
from contextvars import ContextVar

from telethon.errors import FloodPremiumWaitError, FloodWaitError


class FloodBudgetExceeded(RuntimeError):
    """Abort this wave instead of restarting a throttled file from byte zero."""


class _Gate:
    """One or two concurrent leases, without interrupting a lease on shrink."""

    def __init__(self):
        self.limit = 1
        self.active = 0
        self.changed = asyncio.Event()

    def locked(self):
        return self.active >= self.limit

    async def acquire(self):
        while self.locked():
            self.changed.clear()
            await self.changed.wait()
        self.active += 1

    def release(self):
        self.active -= 1
        self.changed.set()

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, *args):
        self.release()


class DownloadLimits:
    """Shared by one job, including all waves and the standard fallback."""

    def __init__(self):
        self.until = 0.0
        self.floods = {}
        self.serial_files = {}
        self.serial_requests = {}

        self.recover_after = {}
        self.successes = {}

    def serialize(self, dc, *, throttled=False):
        if dc not in self.serial_files:
            self.serial_files[dc] = _Gate()
            self.serial_requests[dc] = _Gate()
        self.serial_files[dc].limit = self.serial_requests[dc].limit = 1
        self.successes[dc] = 0
        # A transport-reset fallback stays conservative for this job.
        if not throttled:
            self.recover_after[dc] = float("inf")
        elif self.recover_after.get(dc) != float("inf"):
            self.recover_after[dc] = self.until + 90

    def note_success(self, dc):
        gate = self.serial_requests.get(dc)
        if not gate or gate.limit != 1 or time.monotonic() < self.until:
            return False
        self.successes[dc] += 1
        if self.successes[dc] < 16 or time.monotonic() < self.recover_after[dc]:
            return False
        for slot in (gate, self.serial_files[dc]):
            slot.limit = 2
            slot.changed.set()
        return True


# Telethon connection tasks may outlive the job. Don't retain the job through them.
_current = ContextVar("download_budget", default=None)


def current_budget():
    ref = _current.get()
    return ref() if ref else None


class DownloadBudget:
    max_retries = 64
    max_seconds = 900

    def __init__(self, limits, ctx, msg_id, trace):
        self.limits = limits
        self.ctx = ctx
        self.msg_id = msg_id
        self.trace = trace
        self.retries = self.seconds = self.waiting = 0

    @contextmanager
    def activate(self):
        token = _current.set(weakref.ref(self))
        try:
            yield
        finally:
            _current.reset(token)

    async def _admit(self, dc):
        # Telethon caches waits by request constructor across DCs. Coordinate
        # the deadline globally but only serialize the DC that saw the errors.
        self.waiting += 1
        try:
            while True:
                remaining = self.limits.until - time.monotonic()
                if remaining > 0:
                    await self.ctx.check_control()
                    await asyncio.sleep(min(1, remaining))
                    continue
                lock = self.limits.serial_requests.get(dc)
                if lock is None:
                    return None
                await lock.acquire()
                if self.limits.until <= time.monotonic():
                    return lock
                lock.release()
        finally:
            self.waiting -= 1

    async def call(self, dc, request, send):
        while True:
            lock = await self._admit(dc)
            try:
                result = await send()
            except (FloodWaitError, FloodPremiumWaitError) as exc:
                delay = max(0, exc.seconds) + 5
                limits = self.limits
                limits.until = max(limits.until, time.monotonic() + delay)
                limits.floods[dc] = limits.floods.get(dc, 0) + 1
                gate = limits.serial_requests.get(dc)
                switch = limits.floods[dc] >= 2 and (gate is None or gate.limit == 2)
                if limits.floods[dc] >= 2:
                    limits.serialize(dc, throttled=True)
                self.trace("flood_wait", exception=type(exc).__name__, message=str(exc),
                           offset=request.offset, delay_s=delay, flood_count=self.retries + 1,
                           request_dc=dc, serialized=dc in limits.serial_files)
                if self.retries >= self.max_retries or self.seconds + delay > self.max_seconds:
                    raise FloodBudgetExceeded(
                        f"DC {dc} msg {self.msg_id} offset {request.offset}: FloodWait budget exhausted "
                        f"after {self.retries} retries ({self.seconds}s), next wait {delay}s"
                    ) from exc
                self.retries += 1
                self.seconds += delay
            else:
                if self.limits.note_success(dc):
                    await self.ctx.log(f"[Telegram] DC {dc}: 90s without throttling, allowing two concurrent requests.")
                return result
            finally:
                if lock is not None:
                    lock.release()
            if switch:
                await self.ctx.log(f"[Telegram] DC {dc}: repeated FloodWait, serializing requests and new files.")
            await self.ctx.log(
                f"[Telegram] DC {dc} msg {self.msg_id}: FloodWait retry {self.retries}/{self.max_retries} "
                f"in {delay}s at offset {request.offset}."
            )
