"""Offline regressions for shared disk and resumable transfers."""

import asyncio
import hashlib
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from app.archiver_core import clean_dir
from app.disk_reservations import DiskReservation
from app.job_control import DiskSpaceGuardTriggered
from app.providers.reddit import RedditProvider
from app.providers.telegram import TelegramProvider
from app.server import create_app
from tests.test_db_migration import _make_settings
from tests.test_fast_download import _make_doc_msg
from tests.test_phase3_worker_ws import _FakeTgManager
from tests.test_reddit_provider import _make_ctx

GB = 1024**3


def _app(settings):
    return create_app(settings=settings, tg_manager=_FakeTgManager(settings.staging_dir), start_worker=False)


def test_shared_reservations_count_remaining_bytes_and_release_on_cancel(tmp_path, monkeypatch):
    cfg = _make_settings(tmp_path)
    free = 17
    def read(_path):
        return free

    monkeypatch.setattr("app.server.get_free_disk_gb", read)
    with TestClient(_app(cfg)) as client, DiskReservation(cfg, read) as tg:
        tg.resize(GB)
        request = {"upload_mode": "local", "total_bytes": GB}
        uid = client.post("/api/uploads/init", json=request).json()["upload_id"]
        assert client.post("/api/uploads/init", json={**request, "total_bytes": 1}).status_code == 507
        with pytest.raises(DiskSpaceGuardTriggered):
            tg.resize(GB + 1)
        tg.consume(GB // 2)
        free -= 0.5
        tg.resize(GB // 2)
        assert client.delete(f"/api/uploads/{uid}").is_success
        with pytest.raises(asyncio.CancelledError), DiskReservation(cfg, read) as writer:
            writer.resize(GB)
            raise asyncio.CancelledError
        tg.resize(GB + GB // 2)


def test_file_drop_resume_replay_restart_and_guard(tmp_path, monkeypatch):
    cfg = _make_settings(tmp_path)
    free = 16
    monkeypatch.setattr("app.server.get_free_disk_gb", lambda _: free)
    with TestClient(_app(cfg)) as client:
        uid = client.post("/api/uploads/init", json={"upload_mode": "local", "total_bytes": 6}).json()["upload_id"]
        url = f"/api/uploads/{uid}"
        chunk = url + "/chunk?relpath=a.bin&offset="
        assert client.put(chunk + "0", content=b"abc").is_success
        assert client.put(chunk + "0", content=b"ab").json()["offset"] == 3
        assert client.put(chunk + "1", content=b"BBB").status_code == 409
        assert client.put(chunk + "3", content=b"defg").status_code == 409
        assert client.put(chunk + "5", content=b"z").status_code == 409
    with TestClient(_app(cfg)) as client:
        status = client.get(url + "/status").json()
        assert status["offsets"] == {"a.bin": 3}
        assert status["hashes"]["a.bin"] == [hashlib.sha256(b"abc").hexdigest()]
        free = 15
        assert client.put(chunk + "3", content=b"def").status_code == 507
        free = 16
        assert client.put(chunk + "2", content=b"cdef").json()["offset"] == 6
        assert client.post(url + "/complete").is_success
        assert client.get(url + "/status").status_code == 404
        assert (tmp_path / "upload_inbox" / f"upload_{uid}" / "files/a.bin").read_bytes() == b"abcdef"


@pytest.mark.asyncio
async def test_reddit_replays_uncommitted_pages_and_targets(tmp_path):
    ctx = _make_ctx(tmp_path, [], {"after": "t3_lost", "active_target": "u/Alice",
                                  "pages_fetched": 99, "completed_targets": ["u/Bob"]})
    requests = []

    def listing(request):
        name = request.url.path.split("/")[2].lower()
        requests.append((name, request.url.params.get("after")))
        return httpx.Response(200, json={"data": {"after": None, "children": [{"data": {
            "id": name, "name": "t3_" + name, "score": 50, "author": name,
            "url_overridden_by_dest": f"https://i.redd.it/{name}.jpg",
        }}]}})

    async def download(*, dest_dir, **kwargs):
        (dest_dir / "photo.jpg").write_bytes(b"test image")
        return 1

    provider = RedditProvider(
        http_client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(listing), **kw),
        direct_downloader=download,
    )
    params = {"targets": "u/Alice\nu/Bob", "max_pages": 1, "request_delay_sec": 0}
    for _ in range(2):
        clean_dir(ctx.staging_dir)
        bundles = await provider.run_job(ctx, params, None)
        assert [b.archived_external_ids for b in bundles] == [["alice"], ["bob"]]
        assert ctx.checkpoint["completed_targets"] == [] and not ctx.checkpoint["after"]
    assert requests == [("alice", None), ("bob", None)] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize("failed", ["media", "truncated", "comments"])
async def test_telegram_failure_cannot_advance_channel_or_skip_retry(tmp_path, failed, monkeypatch):
    monkeypatch.setattr("app.providers.telegram._DOWNLOAD_RETRY_DELAYS", (0, 0))
    ctx = _make_ctx(tmp_path, [], {"last_msg_id": 999, "channel_id": -100123})
    ctx.destination = "local"
    channel = -100123
    ctx.db.upsert_telegram_channel(channel, last_msg_id=8)
    starts = []
    msg = _make_doc_msg(10, 3)
    msg.chat_id, msg.raw_text = channel, "#Alice"
    msg.replies = SimpleNamespace(replies=1) if failed == "comments" else None
    broken = True
    downloads = []

    class Client:
        async def get_input_entity(self, ch):
            return ch

        async def get_entity(self, ch):
            return SimpleNamespace(id=ch, title="Channel")

        async def iter_messages(self, entity, min_id=0, reply_to=None, **kw):
            if reply_to:
                if broken:
                    raise RuntimeError("interrupted")
                return
            starts.append(min_id)
            if min_id < msg.id:
                yield msg

        async def get_messages(self, peer, ids):
            assert peer == channel and ids == msg.id
            return msg

        async def download_media(self, msg, file, **kw):
            downloads.append(msg.id)
            if broken and failed == "media":
                return None
            Path(file).write_bytes(b"a" if broken else b"abc")
            return file

    @asynccontextmanager
    async def acquire():
        yield Client()

    ctx.tg_manager = SimpleNamespace(acquire=acquire)
    provider = TelegramProvider()
    params = {"action": "sync_channel", "channel_id": channel, "fetch_comments": True}
    with pytest.raises(RuntimeError, match="incomplete|Comment scan interrupted"):
        await provider.run_job(ctx, params, None)
    if failed != "comments":
        assert downloads == [msg.id] * 3
    assert ctx.db.get_telegram_channel(channel)["last_msg_id"] == 8
    assert not ctx.db.get_archived_telegram_msg_keys(channel)
    broken = False
    clean_dir(ctx.staging_dir)
    await provider.run_job(ctx, params, None)
    assert starts == [8, 8]
    assert ctx.db.get_telegram_channel(channel)["last_msg_id"] == 10
    assert ctx.checkpoint["last_msg_id"] == 10


@pytest.mark.asyncio
async def test_telegram_multipart_retry_uses_original_ciphertext_and_receipts(tmp_path, monkeypatch):
    from app import archiver_core as core

    ctx = _make_ctx(tmp_path, [])
    manager = _FakeTgManager(ctx.staging_dir)
    packed, sent = [], []
    monkeypatch.setattr(type(ctx.settings), "effective_volume_size_mb", property(lambda _: 1))

    async def pack(_, staging, base, password, split):
        packed.append(base.name)
        assert password == ctx.settings.zip_password
        for i in (1, 2):
            Path(f"{base}.{i:03d}").write_bytes(bytes([i]) * 512)

    async def transfer(*, vol_index, vol, client, **kwargs):
        assert not list(ctx.staging_dir.iterdir())
        assert vol.read_bytes() == bytes([vol_index]) * 512
        sent.append(vol_index)
        if sent == [1, 2]:
            raise RuntimeError("interrupted second volume")
        return SimpleNamespace(id=500 + vol_index), client

    monkeypatch.setattr(core, "run_7zip_pack_async", pack)
    monkeypatch.setattr(core, "upload_volume_with_watchdog", transfer)

    async def attempt():
        clean_dir(ctx.archive_dir)
        src = ctx.staging_dir / "bundle"
        src.mkdir(parents=True)
        (src / "data.bin").write_bytes(bytes(1024**2))
        bundle = core.StagedBundle("bundle", src, "reddit", file_count=1, post_date="2026-01-01")
        return await core.pack_upload_and_record(
            job_id=ctx.job_id, settings=ctx.settings, db=ctx.db, tg_manager=manager,
            staging_dir=ctx.staging_dir, archive_dir=ctx.archive_dir, bundles=[bundle],
        )

    with pytest.raises(RuntimeError, match="interrupted second"):
        await attempt()
    pending = ctx.settings.archive_dir / "pending_uploads" / f"job_{ctx.job_id}"
    assert ctx.db.stats()["batches"] == 0
    assert b"telegram_msg_id" not in (pending / "progress.enc").read_bytes()
    remaining = next(pending.glob("*.002"))
    remaining.write_bytes(b"changed")
    with pytest.raises(RuntimeError, match="volume changed"):
        await attempt()
    clean_dir(ctx.staging_dir)
    remaining.write_bytes(bytes([2]) * 512)
    result = await attempt()
    assert sent == [1, 2, 2] and len(packed) == 1
    assert [v["telegram_msg_id"] for v in result["volumes"]] == [501, 502]
    assert ctx.db.stats()["batches"] == 1
    assert not pending.exists()


def test_browser_reselects_and_checks_prefix_before_resume(tmp_path):
    from playwright.sync_api import sync_playwright
    from tests.test_pass2_ui_studio_and_classic import _run_test_server

    with _run_test_server(tmp_path) as (url, cfg, db, _), sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, executable_path=cfg.playwright_chromium_path or None,
                                     args=["--no-sandbox", "--disable-dev-shm-usage"])
        try:
            page = browser.new_page()
            page.goto(url, wait_until="networkidle")
            offsets = []

            def lose_ack(route):
                offsets.append(route.request.url.split("offset=")[-1])
                if len(offsets) == 1:
                    route.fetch()
                    route.abort()
                else:
                    route.continue_()

            page.route("**/api/uploads/*/chunk?*", lose_ack)

            def upload(data):
                page.set_input_files("#dropFilesInput", {"name": "file.bin", "mimeType": "application/octet-stream", "buffer": data})
                page.evaluate("() => startChunkedUpload()")

            upload(b"abcd")
            assert page.locator("#startUploadBtn").inner_text().endswith("Resume Upload")
            page.reload(wait_until="networkidle")
            upload(b"abce")
            assert page.locator("#startUploadBtn").inner_text().endswith("Resume Upload")
            assert not list(cfg.hosted_media_dir.rglob("file.bin"))
            upload(b"abcd")
            assert offsets == ["0"]
            assert next(cfg.hosted_media_dir.rglob("file.bin")).read_bytes() == b"abcd"
        finally:
            browser.close()


@pytest.mark.asyncio
async def test_reddit_partial_direct_failure_keeps_missing_post_retryable(tmp_path):
    ctx = _make_ctx(tmp_path, [])

    def listing(request):
        return httpx.Response(200, json={"data": {"children": [
            {"data": {"id": name, "score": 30, "author": "alice",
                      "url_overridden_by_dest": f"https://i.redd.it/{name}.jpg"}}
            for name in ("saved1", "retry2")
        ]}})

    async def download(*, urls, dest_dir, failed_urls, **kwargs):
        (dest_dir / "saved1.jpg").write_bytes(b"valid")
        failed_urls.add(urls[1])
        return 1

    provider = RedditProvider(
        http_client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(listing), **kw),
        direct_downloader=download,
    )
    bundles = await provider.run_job(ctx, {"targets": "u/Alice", "request_delay_sec": 0}, None)
    assert bundles[0].archived_external_ids == ["saved1"]


def test_physical_file_drop_guard_pauses_queue_and_alerts(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock

    cfg = _make_settings(tmp_path)
    app = _app(cfg)
    alert = AsyncMock()
    monkeypatch.setattr("app.worker.send_discord_alert", alert)
    monkeypatch.setattr("app.server.get_free_disk_gb", lambda _: 14)
    with TestClient(app) as client:
        job = app.state.worker.db.create_job(site_key="upload", job_type="standard", destination="local", params={})
        response = client.post("/api/uploads/init", json={"upload_mode": "local", "total_bytes": 100})
        assert response.status_code == 507
        assert app.state.worker.db.get_job(job["id"])["status"] == "paused"
        alert.assert_awaited_once()
        assert not list(cfg.staging_dir.glob("upload_*"))
