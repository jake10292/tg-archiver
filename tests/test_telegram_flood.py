"""Offline regression for Job 123's repeated GetFile waits on DC 4."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from telethon import types
from telethon.client import users
from telethon.errors import FloodPremiumWaitError, FloodWaitError
from telethon.sessions import MemorySession

from app import telegram_flood as flood
from app.job_control import JobCancelledError
from app.providers.telegram import TelegramProvider
from app.telegram_client import TelegramClient
from app.telegram_fast_dl import FastTelegramDownloader
from tests.test_fast_download import _FakeTelethonClient, _make_doc_msg
from tests.test_reddit_provider import _make_ctx


@pytest.fixture
def clock(monkeypatch):
    now = SimpleNamespace(seconds=0)

    async def sleep(seconds):
        assert 0 < seconds <= 1
        now.seconds += seconds
        await asyncio.sleep(0)

    monkeypatch.setattr(flood, "time", SimpleNamespace(monotonic=lambda: now.seconds))
    monkeypatch.setattr(users, "time", SimpleNamespace(time=lambda: now.seconds))
    monkeypatch.setattr(flood, "asyncio", SimpleNamespace(sleep=sleep, Event=asyncio.Event))
    return now


@pytest.mark.asyncio
@pytest.mark.parametrize("fast", [True, False])
async def test_flood_keeps_first_chunk_and_serializes_dc4(tmp_path, clock, fast):
    logs = []
    ctx = _make_ctx(tmp_path, logs)
    ctx.staging_dir.mkdir(parents=True, exist_ok=True)
    payload = b"x" * 4096 + b"end"
    msg = _make_doc_msg(40, len(payload), 4)
    offsets = []

    async def reply(request, **kw):
        offsets.append(request.offset)
        if len(offsets) in (2, 3, 4):
            error = FloodPremiumWaitError if len(offsets) == 3 else FloodWaitError
            raise error(request, capture=8)
        return types.upload.File(types.storage.FileMp4(), 0, payload[request.offset:request.offset+4096])

    fake = _FakeTelethonClient(payload=payload, file_dc_id=4)
    pool = FastTelegramDownloader(min_file_bytes=1, chunk_size=4096, max_total_senders=1,
                                  sender_factory=fake.make_sender_factory())
    if fast:
        client = fake
        client._call = lambda sender, request: reply(request)
    else:
        session = MemorySession()
        session.set_dc(4, "127.0.0.1", 443)
        client = TelegramClient(session, 123, "synthetic")
        client._sender.send = reply
        pool.is_eligible = lambda *_: None

        async def download(item, *, file, progress_callback):
            await client.download_file(item.document, file, part_size_kb=4, file_size=len(payload),
                                       progress_callback=progress_callback)
            return file

        client.download_media = download
    client.get_messages = AsyncMock()
    try:
        state = {"bytes": {}, "done": 0}
        assert await TelegramProvider()._download_single(
            ctx, client, asyncio.Semaphore(1), -100123, 1, msg, ctx.staging_dir, state, fast_dl=pool,
        )
        assert offsets == [0, 4096, 4096, 4096, 4096]
        assert clock.seconds == 39
        assert set(pool.serial_downloads) == {4} and not pool.dc_resets
        assert sum("serializing requests" in line for line in logs) == 1
        assert state["done"] == 1 and sum(state["bytes"].values()) == len(payload)
        assert next(ctx.staging_dir.iterdir()).read_bytes() == payload
        client.get_messages.assert_not_awaited()
    finally:
        await pool.close()
        if not fast:
            await client.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("limit,seconds,expected", [(2, 900, 2), (64, 5, 0)])
async def test_flood_budget_exhaustion_aborts_without_file_restart(tmp_path, clock, limit, seconds, expected, monkeypatch):
    monkeypatch.setattr(flood.DownloadBudget, "max_retries", limit)
    monkeypatch.setattr(flood.DownloadBudget, "max_seconds", seconds)
    ctx = _make_ctx(tmp_path, [])
    ctx.staging_dir.mkdir(parents=True, exist_ok=True)
    client = _FakeTelethonClient(payload=b"abc", file_dc_id=4)
    client._call = AsyncMock(side_effect=FloodWaitError(None, capture=2))
    client.get_messages = AsyncMock()
    pool = FastTelegramDownloader(min_file_bytes=1, sender_factory=client.make_sender_factory())
    try:
        with pytest.raises(flood.FloodBudgetExceeded):
            await TelegramProvider()._download_single(
                ctx, client, asyncio.Semaphore(1), -100123, 1, _make_doc_msg(40, 3, 4),
                ctx.staging_dir, {"bytes": {}, "done": 0}, fast_dl=pool,
            )
        assert client._call.await_count == expected + 1
        assert pool.active_permits == 0 and not list(ctx.staging_dir.iterdir())
        client.get_messages.assert_not_awaited()
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_flood_cancel_and_cross_file_rpc_lock(clock):
    limits = flood.DownloadLimits()
    limits.serialize(4)
    ctx = SimpleNamespace(log=AsyncMock(), check_control=AsyncMock(side_effect=JobCancelledError()))
    budget = flood.DownloadBudget(limits, ctx, 40, lambda *a, **kw: None)
    req = SimpleNamespace(offset=4096)
    with pytest.raises(JobCancelledError):
        await budget.call(4, req, AsyncMock(side_effect=FloodWaitError(None, capture=60)))
    assert not limits.serial_requests[4].locked() and not budget.waiting
    clock.seconds = 65
    active = 0

    async def send():
        nonlocal active
        active += 1
        await asyncio.sleep(0)
        assert active == 1
        active -= 1

    await asyncio.gather(*(budget.call(4, req, send) for _ in range(4)))


@pytest.mark.asyncio
async def test_dc_recovery_admits_two_then_reduces_on_flood(clock):
    limits = flood.DownloadLimits()
    logs = []
    ctx = SimpleNamespace(log=AsyncMock(side_effect=logs.append), check_control=AsyncMock())
    budget = flood.DownloadBudget(limits, ctx, 40, lambda *a, **kw: None)
    req = SimpleNamespace(offset=0)
    wait = FloodWaitError(None, capture=1)
    await budget.call(4, req, AsyncMock(side_effect=[wait, wait, "ok"]))
    gate = limits.serial_files[4]
    clock.seconds += 89
    for _ in range(18):
        await budget.call(4, req, AsyncMock(return_value="ok"))
    assert gate.limit == 1
    async with gate:
        queued = asyncio.create_task(gate.acquire())
        await asyncio.sleep(0)
        assert not queued.done()
        clock.seconds += 1
        await budget.call(4, req, AsyncMock(return_value="ok"))
        await asyncio.wait_for(queued, 1)
        assert gate.active == 2 and gate.locked()
        assert limits.serial_requests[4].limit == 2
        await budget.call(4, req, AsyncMock(side_effect=[wait, "ok"]))
        assert gate.limit == limits.serial_requests[4].limit == 1
        gate.release()
        assert gate.locked()
    assert not gate.locked() and 5 not in limits.serial_files
    assert sum("two concurrent" in line for line in logs) == 1


@pytest.mark.asyncio
async def test_managed_standard_requests_use_512_kib(tmp_path):
    from app.transfer_log import rpc_context

    session = MemorySession()
    session.set_dc(4, "127.0.0.1", 443)
    client = TelegramClient(session, 123, "synthetic")
    payload = b"x" * 524288 + b"end"
    requests = []

    async def reply(req, **kw):
        requests.append((req.offset, req.limit))
        return types.upload.File(types.storage.FileMp4(), 0, payload[req.offset:req.offset+req.limit])

    client._sender.send = reply
    budget = flood.DownloadBudget(flood.DownloadLimits(), _make_ctx(tmp_path, []), 40, lambda *a, **kw: None)
    token = rpc_context.set({"transfer_mode": "standard", "dc_id": 4})
    try:
        msg = _make_doc_msg(40, len(payload), 4)
        with budget.activate():
            assert await client.download_media(msg.document, file=bytes) == payload
        assert requests == [(0, 524288), (524288, 524288)]
        requests.clear()
        assert await client.download_media(msg.document, file=bytes) == payload
        assert requests[0] == (0, 131072)
    finally:
        rpc_context.reset(token)
        await client.disconnect()
