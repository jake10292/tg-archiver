"""Offline Telegram transfer recovery with real wave reservations and temporary SQLite."""

import asyncio
import errno
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, call

import pytest
from telethon.errors import FileReferenceExpiredError, FloodPremiumWaitError, FloodWaitError

from app.disk_reservations import DiskReservation
from app.job_control import DiskSpaceGuardTriggered, JobCancelledError, JobPausedError
from app.providers import telegram
from app.providers.telegram import _wait_download_retry as real_wait
from app.telegram_fast_dl import FastTelegramDownloader
from tests.test_fast_download import _FakeTelethonClient, _make_doc_msg
from tests.test_reddit_provider import _make_ctx


@pytest.fixture
def transfer(tmp_path, monkeypatch):
    logs = []
    ctx = _make_ctx(tmp_path, logs)
    ctx.settings = replace(ctx.settings, disk_guard_min_free_gb=15)
    ctx.staging_dir.mkdir(parents=True, exist_ok=True)
    msg = _make_doc_msg(157096, 6)
    msg.chat_id = -100654
    wait = AsyncMock()
    monkeypatch.setattr(telegram, "_wait_download_retry", wait)
    with DiskReservation(ctx.settings, reader=lambda _: 52) as reservation:
        reservation.resize(16)  # Six bytes for this file, ten for a sibling.
        progress = {"reservation": reservation, "done": 0, "bytes": {}}

        async def run(client, fast_dl=None):
            return await telegram.TelegramProvider()._download_single(
                ctx, client, asyncio.Semaphore(1), -100123, 1, msg, ctx.staging_dir,
                progress, fast_dl=fast_dl,
            )

        yield SimpleNamespace(ctx=ctx, msg=msg, logs=logs, wait=wait, run=run,
                              progress=progress, reservation=reservation, folder=ctx.staging_dir)


@pytest.mark.asyncio
@pytest.mark.parametrize("first", [None, b"", b"abc", ConnectionResetError("DC disconnected")])
async def test_missing_short_or_interrupted_download_recovers(transfer, first):
    t = transfer
    fresh = _make_doc_msg(t.msg.id, 6)
    fresh.document.file_reference = b"fresh"
    seen = []

    async def download(msg, *, file, progress_callback):
        seen.append(msg)
        out = Path(file + ".mp4")
        if msg is fresh:
            out.write_bytes(b"abcdef")  # No final callback.
            return str(out)
        if first is None:
            return None
        if isinstance(first, Exception):
            Path(file + ".mp4.part").write_bytes(b"ab")
            progress_callback(2, 6)
            raise first
        out.write_bytes(first)
        progress_callback(len(first), 6)
        return str(out)

    async def refresh(peer, ids):
        assert (peer, ids) == (t.msg.chat_id, t.msg.id)
        assert not list(t.folder.iterdir())
        assert t.reservation.remaining == 16
        assert sum(t.progress["bytes"].values()) == t.progress["done"] == 0
        return fresh

    assert await t.run(SimpleNamespace(download_media=download, get_messages=refresh))
    assert seen == [t.msg, fresh]
    t.wait.assert_awaited_once_with(t.ctx, 2)
    assert t.reservation.remaining == 10
    assert sum(t.progress["bytes"].values()) == 6 and t.progress["done"] == 1
    saved, = t.folder.iterdir()
    assert saved.read_bytes() == b"abcdef"
    assert saved.stat().st_mtime == t.msg.date.timestamp()
    cause = "ConnectionResetError: DC disconnected" if isinstance(first, Exception) else (
        f"actual={len(first or b'')} bytes, expected=6 bytes"
    )
    assert any("157096" in line and "Retrying" in line and cause in line for line in t.logs)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["truncated", "cdn"])
async def test_cross_dc_parallel_transfer_uses_fresh_standard_final_attempt(transfer, failure):
    t = transfer
    client = _FakeTelethonClient(payload=b"abc", file_dc_id=5, home_dc_id=1,
                                 fail_mode="cdn" if failure == "cdn" else "")
    fast = FastTelegramDownloader(min_file_bytes=1, sender_factory=client.make_sender_factory())
    refreshed = []

    async def refresh(peer, ids):
        assert not list(t.folder.iterdir())
        assert t.reservation.remaining == 16
        fresh = _make_doc_msg(ids, 6, dc_id=5)
        fresh.document.file_reference = bytes([len(refreshed)])
        refreshed.append(fresh)
        if len(refreshed) == 2:
            client.payload = b"abcdef"
        return fresh

    client.get_messages = refresh
    client.download_media = AsyncMock(wraps=client.download_media)
    try:
        assert await t.run(client, fast)
        assert client.chunk_calls == 2
        assert client.download_media.await_count == 1
        assert client.download_media.await_args.args[0] is refreshed[1]
        assert t.wait.await_args_list == [call(t.ctx, 2), call(t.ctx, 20)]
        assert t.reservation.remaining == 10 and sum(t.progress["bytes"].values()) == 6
        assert any("157096" in line and "standard Telethon" in line for line in t.logs)
        assert any(("3/6 bytes" if failure == "truncated" else "FileCdnRedirect") in line for line in t.logs)
    finally:
        await fast.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [None, FileReferenceExpiredError(None), OSError(errno.EIO, "read failed"),
                                   RuntimeError("transfer interrupted")])
async def test_exhaustion_logs_cause_and_discards_all_partial_bytes(transfer, error):
    t = transfer

    async def download(msg, *, file, progress_callback):
        Path(file).write_bytes(b"ab")
        progress_callback(2, 6)
        if error:
            raise error
        return file

    client = SimpleNamespace(download_media=AsyncMock(side_effect=download),
                             get_messages=AsyncMock(return_value=_make_doc_msg(t.msg.id, 1)))
    assert not await t.run(client)
    assert client.download_media.await_count == 3 and client.get_messages.await_count == 2
    assert t.wait.await_count == 2
    assert not list(t.folder.iterdir())
    assert t.progress["done"] == sum(t.progress["bytes"].values()) == 0
    assert t.reservation.remaining == 10
    assert "157096" in t.logs[-1] and "Download failed" in t.logs[-1]
    cause = f"{type(error).__name__}: {error}" if error else "actual=2 bytes, expected=6 bytes"
    assert cause in t.logs[-1]


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [JobPausedError(), JobCancelledError(), DiskSpaceGuardTriggered(14, 15),
                                   OSError(errno.ENOSPC, "full")])
async def test_abort_never_refreshes_sleeps_or_falls_back(transfer, error):
    t = transfer
    client = _FakeTelethonClient(payload=b"abcdef")
    client._call = AsyncMock(side_effect=error)
    client.get_messages = AsyncMock()
    fast = FastTelegramDownloader(min_file_bytes=1, sender_factory=client.make_sender_factory())
    try:
        with pytest.raises(type(error)) as caught:
            await t.run(client, fast)
        assert caught.value is error
        assert client._call.await_count == 1
        assert not client.standard_downloads and not list(t.folder.iterdir())
        client.get_messages.assert_not_awaited()
        t.wait.assert_not_awaited()
    finally:
        await fast.close()


@pytest.mark.asyncio
async def test_disk_guard_rechecks_before_retry(transfer):
    t = transfer

    async def download(msg, *, file, progress_callback):
        Path(file).write_bytes(b"abc")
        progress_callback(3, 6)
        t.reservation.reader = lambda _: 15
        return file

    client = SimpleNamespace(download_media=download, get_messages=AsyncMock())
    with pytest.raises(DiskSpaceGuardTriggered):
        await t.run(client)
    assert not list(t.folder.iterdir())
    t.wait.assert_not_awaited()
    client.get_messages.assert_not_awaited()


@pytest.mark.asyncio
async def test_cooldown_interrupts_on_control(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(telegram.asyncio, "sleep", sleep)
    ctx = SimpleNamespace(check_control=AsyncMock(side_effect=[None, JobCancelledError()]))
    with pytest.raises(JobCancelledError):
        await telegram._wait_download_retry(ctx, 20)
    sleep.assert_awaited_once_with(1)


@pytest.mark.asyncio
@pytest.mark.parametrize("flood", [FloodWaitError, FloodPremiumWaitError])
async def test_flood_wait_respected_and_refresh_failure_bounded(transfer, flood):
    t = transfer
    client = SimpleNamespace(download_media=AsyncMock(side_effect=flood(None, capture=30)),
                             get_messages=AsyncMock(side_effect=ConnectionError("refresh failed")))
    assert not await t.run(client)
    assert t.wait.await_args_list == [call(t.ctx, 35), call(t.ctx, 20)]
    assert client.get_messages.await_count == 2
    assert "ConnectionError: refresh failed" in t.logs[-1]


@pytest.mark.asyncio
async def test_three_video_album_retries_only_incomplete_member_before_commit(tmp_path, monkeypatch):
    ctx = _make_ctx(tmp_path, [])
    ctx.destination = "local"
    channel = -100123
    ctx.db.upsert_telegram_channel(channel, last_msg_id=8)
    messages = [_make_doc_msg(i, 6) for i in (9, 10, 11)]
    for msg in messages:
        msg.chat_id, msg.raw_text, msg.grouped_id = channel, "#Alice", 123
    transfers = []

    async def cooldown(context, delay):
        assert delay == 2
        assert context.db.get_telegram_channel(channel)["last_msg_id"] == 8
        assert not context.db.get_archived_telegram_msg_keys(channel)

    monkeypatch.setattr(telegram, "_wait_download_retry", cooldown)

    class Client:
        async def get_input_entity(self, ch):
            return ch

        async def get_entity(self, ch):
            return SimpleNamespace(id=ch, title="Album")

        async def iter_messages(self, entity, **kwargs):
            for item in messages:
                yield item

        async def get_messages(self, peer, ids):
            assert (peer, ids) == (channel, 10)
            return _make_doc_msg(ids, 6)

        async def download_media(self, item, *, file, progress_callback):
            transfers.append(item.id)
            data = b"abc" if item is messages[1] else b"abcdef"
            Path(file).write_bytes(data)
            progress_callback(len(data), 6)
            return file

    @asynccontextmanager
    async def acquire():
        yield Client()

    ctx.tg_manager = SimpleNamespace(acquire=acquire)
    await telegram.TelegramProvider().run_job(
        ctx, {"action": "sync_channel", "channel_id": channel, "fetch_comments": False}, None,
    )
    assert sorted(transfers) == [9, 10, 10, 11]
    assert ctx.db.get_archived_telegram_msg_keys(channel) == {(channel, i) for i in (9, 10, 11)}
    assert ctx.checkpoint["last_msg_id"] == ctx.db.get_telegram_channel(channel)["last_msg_id"] == 11


@pytest.mark.asyncio
async def test_cross_dc_rpc_exhaustion_recycles_transport_and_recovers(transfer, monkeypatch):
    from tests.test_fast_download import _FakeSender

    t = transfer
    client = _FakeTelethonClient(payload=b"abcdef")
    client._borrow_sender_lock = asyncio.Lock()
    client._borrowed_senders = {}
    fast = FastTelegramDownloader(min_file_bytes=1, sender_factory=client.make_sender_factory())
    client.get_messages = AsyncMock(return_value=t.msg)
    failure = ValueError("Request was unsuccessful 6 time(s)")
    client._call = AsyncMock(side_effect=failure)
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    exported = []

    def install_sender():
        sender = _FakeSender(5)
        exported.append(sender)
        client._borrowed_senders[5] = (SimpleNamespace(_n=0), sender)
        fast._remote_dc_auth_keys[5] = b"synthetic"

    async def wait(ctx, seconds):
        assert exported[-1].disconnected
        assert not client._borrowed_senders and not fast._remote_dc_auth_keys
        assert all(s.disconnected for s in client.created_senders)
        assert t.reservation.remaining == 16
        install_sender()

    install_sender()
    t.wait.side_effect = wait
    standard = client.download_media

    async def download(*args, **kwargs):
        if len(exported) == 3:
            raise failure
        return await standard(*args, **kwargs)

    client.download_media = AsyncMock(side_effect=download)
    try:
        assert await t.run(client, fast)
        assert t.wait.await_args_list == [call(t.ctx, n) for n in (2, 20, 90)]
        assert client.download_media.await_count == 2
        assert client.get_messages.await_count == 3
        assert t.progress["done"] == 1 and t.reservation.remaining == 10
    finally:
        await fast.close()


@pytest.mark.asyncio
async def test_real_telethon_failed_iteration_returns_borrow_between_jobs(tmp_path):
    from telethon.sessions import MemorySession
    from app.telegram_client import TelegramClient
    from tests.test_fast_download import _FakeSender

    session = MemorySession()
    session.set_dc(1, "127.0.0.1", 443)
    client = TelegramClient(session, 123, "synthetic")
    first, second = _FakeSender(5), _FakeSender(5)
    client._create_exported_sender = AsyncMock(side_effect=[first, second])
    client._call = AsyncMock(side_effect=ValueError("Request was unsuccessful 6 time(s)"))
    msg = _make_doc_msg(40, 6)
    job = FastTelegramDownloader()
    with pytest.raises(ValueError, match="unsuccessful"):
        await client.download_file(msg.document, tmp_path / "part")
    assert client._borrowed_senders[5][0]._n == 0
    # A sibling lease still using this DC must survive reset.
    sibling = await client._borrow_exported_sender(5)
    assert not await job.reset_download_dc(client, 5)
    assert not first.disconnected
    await job.close()
    assert not first.disconnected
    await client._return_exported_sender(sibling)
    assert first.disconnected and 5 not in client._borrowed_senders
    assert await client._borrow_exported_sender(5) is second
    await client._return_exported_sender(second)
    await client.disconnect()


@pytest.mark.asyncio
async def test_four_fast_files_share_six_senders_before_any_file_finishes(tmp_path):
    payload = b"x" * (4096 * 8)
    client = _FakeTelethonClient(payload=payload)
    fast = FastTelegramDownloader(concurrent_files=4, connections_per_file=4, chunk_size=4096,
                                  min_file_bytes=1, sender_factory=client.make_sender_factory())
    started = set()
    all_started = asyncio.Event()
    rpc = client._call

    async def barrier(sender, req):
        started.add(req.location.id)
        if len(started) == 4:
            all_started.set()
        await all_started.wait()
        return await rpc(sender, req)

    client._call = barrier
    try:
        downloads = [
            telegram.TelegramProvider()._download_with_stall(
                client, _make_doc_msg(i, len(payload), 4 + i % 2), tmp_path / str(i),
                60, lambda *_: None, fast_dl=fast,
            ) for i in range(4)
        ]
        files = await asyncio.wait_for(asyncio.gather(*downloads), 3)
        assert all(Path(path).read_bytes() == payload for path in files)
        assert client.max_active_calls == 6
    finally:
        await fast.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [JobCancelledError(), JobPausedError(), DiskSpaceGuardTriggered(14, 15),
                                   OSError(errno.ENOSPC, "full"), None])
async def test_cross_dc_cooldown_abort_or_bounded_exhaustion(transfer, monkeypatch, error):
    t = transfer
    client = _FakeTelethonClient(payload=b"abcdef")
    client.get_messages = AsyncMock(return_value=t.msg)
    client.download_media = AsyncMock(side_effect=TimeoutError("Stalled over 60s"))
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    if error:
        async def interrupt(ctx, delay):
            if delay == 90:
                ctx.check_control = AsyncMock(side_effect=error)
                await real_wait(ctx, delay)

        t.wait.side_effect = interrupt
        with pytest.raises(type(error)) as caught:
            await t.run(client)
        assert caught.value is error
        sleep.assert_not_awaited()
        assert client.download_media.await_count == 3
    else:
        assert not await t.run(client)
        assert client.download_media.await_count == 4
    assert t.wait.await_args_list == [call(t.ctx, n) for n in (2, 20, 90)]
    assert not list(t.folder.iterdir()) and t.progress["done"] == 0


@pytest.mark.asyncio
async def test_dc_reset_drains_only_affected_senders_on_return():
    client = _FakeTelethonClient(payload=b"abcdef")
    fast = FastTelegramDownloader(sender_factory=client.make_sender_factory())
    try:
        active = await fast._borrow_sender(client, 4)
        idle = await fast._borrow_sender(client, 4)
        other = await fast._borrow_sender(client, 5)
        await fast._release_sender(4, idle)
        await fast._release_sender(5, other)
        await fast.reset_download_dc(client, 4)
        assert idle.disconnected and not active.disconnected and not other.disconnected
        await fast._release_sender(4, active)
        assert active.disconnected
        fresh = await fast._borrow_sender(client, 4)
        assert fresh not in (active, idle)
        assert await fast._borrow_sender(client, 5) is other
        await fast._release_sender(4, fresh)
        await fast._release_sender(5, other)
    finally:
        await fast.close()


@pytest.mark.asyncio
async def test_file_admission_wait_does_not_start_watchdog(tmp_path, monkeypatch):
    client = _FakeTelethonClient(payload=b"abcdef")
    fast = FastTelegramDownloader(sender_factory=client.make_sender_factory())
    slot = await fast._file_slots.get()
    now = 0
    monkeypatch.setattr(telegram, "time", SimpleNamespace(monotonic=lambda: now))
    original_wait = asyncio.wait

    async def tick(tasks, timeout):
        nonlocal now
        if not now:
            await asyncio.sleep(0)
            now = 75  # Still waiting at the first watchdog poll.
            fast._file_slots.put_nowait(slot)
            return
        await original_wait(tasks, timeout=timeout)

    monkeypatch.setattr(asyncio, "wait", tick)
    try:
        path = await telegram.TelegramProvider()._download_with_stall(
            client, _make_doc_msg(42, 6), tmp_path / "42", 60, lambda *_: None, fast_dl=fast,
        )
        assert Path(path).read_bytes() == client.payload
    finally:
        await fast.close()


def test_telethon_transport_classes():
    from telethon import errors

    for exc in (errors.ServerError(None, "internal"), errors.RpcCallFailError(None),
                errors.RpcMcgetFailError(None), errors.TimedOutError(None, "timeout")):
        assert telegram._transport_failure(exc)
    assert not telegram._transport_failure(FloodWaitError(None, capture=60))
    assert not telegram._transport_failure(FileReferenceExpiredError(None))


@pytest.mark.asyncio
async def test_job123_dc4_stalls_rpc_exhaustion_and_serial_fallback(transfer, monkeypatch):
    import json
    import logging
    from app.transfer_log import TransferLog

    t = transfer
    t.msg.id = 58
    t.msg.document.dc_id = 4
    client = _FakeTelethonClient(payload=b"abcdef", file_dc_id=4)
    client.get_messages = AsyncMock(return_value=t.msg)
    pool = FastTelegramDownloader(min_file_bytes=1, sender_factory=client.make_sender_factory())
    log = TransferLog(t.ctx.settings)
    log.attach()
    modes = []

    async def download(client, msg, target, timeout, progress, *, fast_dl, **kwargs):
        modes.append(bool(fast_dl))
        progress(2, 6)
        if fast_dl:
            raise TimeoutError("Stalled over 60s on msg 58")
        logging.getLogger("telethon.client.users").warning("Telegram is having internal issues RpcMcgetFailError")
        raise ValueError("Request was unsuccessful 6 time(s)")

    monkeypatch.setattr(telegram.TelegramProvider, "_download_with_stall", staticmethod(download))
    try:
        assert not await t.run(client, pool)
        assert modes == [True, True, False, False]
        assert t.wait.await_args_list == [call(t.ctx, n) for n in (2, 20, 90)]
        assert pool.dc_resets == {4: 4}
        assert set(pool.serial_downloads) == {4}
        rows = [json.loads(line) for line in Path(log.baseFilename).read_text().splitlines()]
        errors = [r for r in rows if r["event"] == "failure"]
        assert [r["exception"] for r in errors] == ["TimeoutError"] * 2 + ["ValueError"] * 2
        assert all(r["bytes_downloaded"] == 2 and r["expected_bytes"] == 6 for r in errors)
        assert [r["attempt"] for r in rows if r["event"] == "telethon"] == [3, 4]
        assert all(r["dc_id"] == 4 and r["msg_id"] == 58 and r["job_id"] == t.ctx.job_id for r in rows)

        active = 0

        async def recovered(client, msg, target, timeout, progress, *, fast_dl, **kwargs):
            nonlocal active
            assert fast_dl is None
            active += 1
            await asyncio.sleep(0)
            assert active == 1
            active -= 1
            target.write_bytes(b"abcdef")
            return target

        monkeypatch.setattr(telegram.TelegramProvider, "_download_with_stall", staticmethod(recovered))
        assert all(await asyncio.gather(*[
            telegram.TelegramProvider()._download_single(
                t.ctx, client, asyncio.Semaphore(1), -100123, 1, _make_doc_msg(i, 6, 4),
                t.folder, {"bytes": {}, "done": 0}, fast_dl=pool,
            ) for i in (69, 70)
        ]))
    finally:
        log.close()
        await pool.close()


@pytest.mark.asyncio
async def test_worker_log_rotates_survives_reopen_and_preserves_broadcast(tmp_path):
    import json
    from app.transfer_log import TransferLog
    from app.worker import JobQueueManager

    ctx = _make_ctx(tmp_path, [])
    worker = JobQueueManager(settings=ctx.settings, db=ctx.db, tg_manager=ctx.tg_manager, registry=None)
    queue = worker.subscribe()
    for run in range(2):
        log = TransferLog(ctx.settings, max_bytes=512, backups=2)
        log.attach()
        try:
            for i in range(20 if not run else 1):
                msg = f"job {run}/{i} {ctx.settings.zip_password} https://example.invalid/private"
                await worker._append_log(123, msg)
                assert queue.get_nowait()["line"] == msg
        finally:
            log.close()
    files = list((tmp_path / "logs").glob("tg_transfer.log*"))
    assert len(files) == 3
    assert all(p.stat().st_size <= 512 and p.stat().st_mode & 0o077 == 0 for p in files)
    content = "".join(p.read_text() for p in files)
    assert "private" not in content and ctx.settings.zip_password not in content
    assert "job 0/19" in content and "job 1/0" in content
    assert all(json.loads(line)["job_id"] == 123 for line in content.splitlines())


@pytest.mark.asyncio
@pytest.mark.parametrize("target_mb", [1, 2])
async def test_only_full_remote_batch_committed_before_later_failure(tmp_path, monkeypatch, target_mb):
    ctx = _make_ctx(tmp_path, [])
    ctx.settings = replace(ctx.settings, max_batch_mb=target_mb, wave_target_mb=1, max_bundle_msgs=1)
    ctx.destination = "local"
    channel = -100123
    ctx.db.upsert_telegram_channel(channel, last_msg_id=0)
    messages = [_make_doc_msg(i, 1048576, 4) for i in (58, 70)]
    for msg in messages:
        msg.chat_id, msg.raw_text = channel, "#Album"
    monkeypatch.setattr(telegram, "_wait_download_retry", AsyncMock())

    class Client:
        session = SimpleNamespace(dc_id=1)

        async def get_input_entity(self, ch):
            return ch

        async def get_entity(self, ch):
            return SimpleNamespace(id=ch, title="Album")

        async def iter_messages(self, entity, **kwargs):
            for item in messages:
                yield item

        async def get_messages(self, peer, ids):
            return messages[1]

        async def download_media(self, item, *, file, progress_callback):
            if item.id == 70:
                raise TimeoutError("stall")
            Path(file).write_bytes(b"x" * 1048576)
            return file

    @asynccontextmanager
    async def acquire():
        yield Client()

    ctx.tg_manager = SimpleNamespace(acquire=acquire)
    with pytest.raises(RuntimeError, match="incomplete.*70"):
        await telegram.TelegramProvider().run_job(
            ctx, {"action": "sync_channel", "channel_id": channel, "fetch_comments": False}, None,
        )
    committed = target_mb == 1
    assert ctx.db.get_archived_telegram_msg_keys(channel) == ({(channel, 58)} if committed else set())
    assert ctx.checkpoint.get("last_msg_id", 0) == ctx.db.get_telegram_channel(channel)["last_msg_id"] == (58 if committed else 0)


@pytest.mark.asyncio
async def test_managed_rpc_exposes_short_flood_without_changing_sibling_threshold(monkeypatch):
    from telethon.sessions import MemorySession
    from telethon.tl import functions, types
    from app.telegram_client import TelegramClient
    from app.transfer_log import rpc_context

    client = TelegramClient(MemorySession(), 123, "synthetic", flood_sleep_threshold=60)
    request = functions.upload.GetFileRequest(
        types.InputDocumentFileLocation(1, 2, b"ref", ""), offset=0, limit=4096,
    )
    sender = SimpleNamespace(send=AsyncMock(side_effect=FloodWaitError(request, capture=25)))
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)

    async def sibling():
        return client.flood_sleep_threshold

    task = asyncio.create_task(sibling())
    token = rpc_context.set({"transfer_mode": "standard"})
    try:
        with pytest.raises(FloodWaitError) as caught:
            await client._call(sender, request)
        assert caught.value.seconds == 25
        assert await task == 60
        sleep.assert_not_awaited()
    finally:
        rpc_context.reset(token)
        await client.disconnect()
    assert client.flood_sleep_threshold == 60
