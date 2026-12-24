"""Sequential channel waves with synthetic Telegram and isolated SQLite."""
import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from app import archiver_core
from app.providers.telegram import TelegramProvider, _download_slot
from app.telegram_flood import DownloadLimits
from tests.test_fast_download import _make_doc_msg
from tests.test_reddit_provider import _make_ctx


@pytest.mark.asyncio
async def test_gated_files_leave_capacity_for_other_dcs():
    limits = DownloadLimits()
    limits.serialize(5)
    sem = asyncio.Semaphore(2)
    order = []

    async def run(dc):
        async with _download_slot(sem, limits, dc):
            order.append(dc)

    async with _download_slot(sem, limits, 5):
        queued = asyncio.create_task(run(5))
        await asyncio.sleep(0)
        await asyncio.wait_for(run(4), 1)
        assert not queued.done()
    await queued
    assert order == [4, 5]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, "upload", "download"])
@pytest.mark.parametrize("dc, size", [(4, 1048576), (1, 1048576)])
async def test_channel_waits_for_mirror_and_checkpoint(tmp_path, monkeypatch, failure, dc, size):
    ctx = _make_ctx(tmp_path, [])
    ctx.settings = replace(ctx.settings, max_batch_mb=1, wave_target_mb=1, wave_max_files=1, max_bundle_msgs=1)
    channel = -100123
    ctx.db.upsert_telegram_channel(channel, last_msg_id=0)
    items = [_make_doc_msg(i, size, dc) for i in (10, 20)]
    for item in items:
        item.chat_id, item.raw_text = channel, "#Album"
    downloads = []
    mirrored = []
    packed = []
    sent = []
    leases = 0
    snapshots = []
    save = ctx.save_checkpoint

    async def checkpoint(updates):
        assert mirrored == sent
        snapshots.append((updates["last_msg_id"], list(sent)))
        return await save(updates)

    ctx.save_checkpoint = checkpoint

    class Client:
        session = SimpleNamespace(dc_id=1)

        async def get_input_entity(self, ch):
            return ch

        async def get_entity(self, ch):
            return SimpleNamespace(id=ch, title="Album")

        async def iter_messages(self, entity, **kwargs):
            for item in items:
                yield item

        async def get_messages(self, peer, ids):
            return items[1]

        async def download_media(self, msg, *, file, progress_callback):
            downloads.append(msg.id)
            assert leases == 1
            if msg.id == 20:
                assert mirrored == sent == [10]
                assert snapshots == [(10, [10])]
                assert ctx.db.get_telegram_channel(channel)["last_msg_id"] == 10
                assert not list(ctx.staging_dir.rglob("*.bin"))
                if failure == "download":
                    return None
            Path(file + ".bin").write_bytes(bytes([msg.id]) * msg.document.size)
            return file + ".bin"

    client = Client()

    @asynccontextmanager
    async def acquire():
        nonlocal leases
        leases += 1
        try:
            yield client
        finally:
            leases -= 1

    async def pack(exe, staging, base, password, split):
        path, = staging.rglob("*.bin")
        packed.append(path.read_bytes()[0])
        Path(f"{base}.001").write_bytes(bytes([packed[-1]]))

    async def transfer(*, vol, **kwargs):
        assert kwargs["client"] is client
        item = vol.read_bytes()[0]
        await asyncio.sleep(0)
        assert not list(ctx.staging_dir.iterdir())
        assert downloads[-1] == item
        if failure == "upload":
            raise RuntimeError("upload failed")
        sent.append(item)
        return SimpleNamespace(id=item + 500), client

    async def mirror(*args, **kwargs):
        await asyncio.sleep(0)
        assert downloads[-1] == sent[-1]
        mirrored.append(sent[-1])

    monkeypatch.setattr(ctx.db, "get_mirror_settings", lambda _: {"enabled": True, "channel_id": -100999})
    monkeypatch.setattr(archiver_core, "auto_mirror_uploaded_volumes", mirror)

    async def skip_delay(ctx, delay):
        pass

    ctx.tg_manager = SimpleNamespace(acquire=acquire)
    monkeypatch.setattr(archiver_core, "run_7zip_pack_async", pack)
    monkeypatch.setattr(archiver_core, "upload_volume_with_watchdog", transfer)
    monkeypatch.setattr("app.providers.telegram._wait_download_retry", skip_delay)
    run = TelegramProvider().run_job(ctx, {"action": "sync_channel", "channel_id": channel,
                                           "fetch_comments": False}, None)
    async with asyncio.timeout(8):
        if failure == "upload":
            with pytest.raises(RuntimeError, match="upload failed"):
                await run
            assert downloads == [10] and not snapshots and not leases
            assert ctx.db.get_telegram_channel(channel)["last_msg_id"] == 0
            return
        if failure == "download":
            with pytest.raises(RuntimeError, match="incomplete.*20"):
                await run
        else:
            await run
    assert not leases
    expected = [10] if failure else [10, 20]
    assert sent == packed == expected
    assert snapshots[0] == (10, [10])
    assert all(cursor == ids[-1] for cursor, ids in snapshots)
    assert ctx.db.get_telegram_channel(channel)["last_msg_id"] == expected[-1]
    assert ctx.db.get_archived_telegram_msg_keys(channel) == {(channel, i) for i in expected}


def test_live_rate_only_counts_the_current_phase():
    from app.telemetry import RollingRateTracker

    tracker = RollingRateTracker()
    tracker.record_delta(20 * 1024**2, phase="packing_7z", now=1)
    tracker.record_delta(8 * 1024**2, phase="uploading", now=2)
    tracker.record_delta(4 * 1024**2, phase="downloading", now=3)
    snap = tracker.snapshot(now=5)
    assert snap["live_phase"] == "downloading"
    assert snap["live_mb_s"] == 2
    assert "live_download_mb_s" not in snap and "live_upload_mb_s" not in snap
    tracker.touch_activity(phase="uploading", now=5)
    assert tracker.snapshot(now=5)["live_mb_s"] == 0
    tracker.record_delta(12 * 1024**2, phase="uploading", now=5)
    snap = tracker.snapshot(now=6)
    assert snap["live_phase"] == "uploading" and snap["live_mb_s"] == 12


@pytest.mark.asyncio
async def test_large_first_keeps_missing_result_with_original_album_position(tmp_path, monkeypatch):
    ctx = _make_ctx(tmp_path, [])
    channel = -100123
    messages = [_make_doc_msg(i, size, 5) for i, size in [(10, 30), (11, 100), (12, 60)]]
    for msg in messages:
        msg.chat_id = channel
    seen = []
    provider = TelegramProvider()

    async def download(ctx, client, sem, chat_id, idx, msg, *args, **kwargs):
        seen.append((idx, msg.id))
        return msg.id != 12

    monkeypatch.setattr(provider, "_download_single", download)
    item = dict(bundle=messages, is_comment=False, parent_id=None, parent_text="", checkpoint_id=12)
    with pytest.raises(RuntimeError, match="incomplete for message.*12"):
        await provider._download_wave(ctx, None, asyncio.Semaphore(1), channel, [item], {}, {}, None)
    assert seen == [(2, 11), (3, 12), (1, 10)]


@pytest.mark.asyncio
@pytest.mark.parametrize("dc", [1, 5])
async def test_small_thread_waves_accumulate_until_staged_target_then_feed_drain(tmp_path, monkeypatch, dc):
    logs = []
    ctx = _make_ctx(tmp_path, logs)
    ctx.settings = replace(ctx.settings, max_batch_mb=1750, wave_target_mb=250,
                           max_bundle_msgs=1, tg_fast_download_min_mb=200)
    channel, discussion = -100123, -100456
    ctx.db.upsert_telegram_channel(channel, last_msg_id=0)
    mib = 1024**2
    posts, threads, batches = [], {}, []
    drained = False
    for i in range(1, 18):
        # Estimates intentionally understate the sparse files written below.
        parent = _make_doc_msg(i, 10 * mib, dc)
        parent.chat_id, parent.raw_text = channel, "#Album"
        chatter = _make_doc_msg(200 + i, 0, dc)
        chatter.chat_id, chatter.raw_text = discussion, "6"
        chatter.document = chatter.media = None
        replies = [chatter]
        if i <= 15:
            media = _make_doc_msg(100 + i, 15 * mib, dc)
            media.chat_id, media.raw_text = discussion, ""
            replies.insert(0, media)
        parent.replies = SimpleNamespace(comments=True, replies=len(replies))
        threads[i] = replies
        posts.append(parent)

    class Client:
        session = SimpleNamespace(dc_id=1)

        async def get_input_entity(self, ch):
            return ch

        async def get_entity(self, ch):
            return SimpleNamespace(id=ch, title="Thread")

        async def iter_messages(self, entity, reply_to=None, **kwargs):
            nonlocal drained
            for msg in (posts if reply_to is None else threads[reply_to]):
                yield msg
            if reply_to is None:
                drained = True

        async def download_media(self, msg, *, file, progress_callback):
            size = (100 if msg.id <= 15 else 25 if msg.id == 16 else 15) * mib
            with Path(file + ".bin").open("wb") as out:
                out.truncate(size)
            progress_callback(size, size)
            return file + ".bin"

    @asynccontextmanager
    async def acquire():
        yield Client()

    async def archive(ctx, client, bundles):
        staged = archiver_core.folder_size_bytes(ctx.staging_dir)
        batches.append((sum(b.file_count for b in bundles), staged // mib, drained))
        archiver_core.clean_dir(ctx.staging_dir)

    ctx.tg_manager = SimpleNamespace(acquire=acquire)
    provider = TelegramProvider()
    monkeypatch.setattr(provider, "_archive_bundles", archive)
    await provider.run_job(ctx, dict(action="sync_channel", channel_id=channel,
                                     fetch_comments=True, smart_ai_assist=False), None)
    assert sum(line.startswith("[Wave]") for line in logs) == 17
    assert batches == [(31, 1750, False), (1, 15, True)]
    assert ctx.checkpoint["last_msg_id"] == 17
