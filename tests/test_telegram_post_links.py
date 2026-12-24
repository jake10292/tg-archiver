"""Offline post-link coverage using temporary SQLite, simulated peers and Chromium."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from PIL import Image
from telethon import functions

from app.job_control import JobCancelledError
from app.providers.telegram import TelegramProvider, parse_telegram_post_link
from tests.test_fast_download import _make_doc_msg
from tests.test_phase3_worker_ws import _FakeTgClientForUpload
from tests.test_reddit_provider import _make_ctx
from tests.test_ui_themes import _browser

CHANNEL = -1001234567890
DISCUSSION = -1002345678901


@pytest.mark.parametrize("url,peer,topic,single,comment", [
    ("https://t.me/Channel/89", "channel", None, False, None),
    ("https://t.me/s/channel/89?single", "channel", None, True, None),
    ("t.me/channel/12/89?single&comment=45", "channel", 12, True, 45),
    ("https://t.me/c/1234567890/89", CHANNEL, None, False, None),
    ("https://t.me/c/1234567890/12/89?comment=45", CHANNEL, 12, False, 45),
])
def test_post_link_parser(url, peer, topic, single, comment):
    link = parse_telegram_post_link(url)
    assert (link.peer, link.message_id, link.topic_id, link.single, link.comment_id) == (
        peer, 89, topic, single, comment,
    )


@pytest.mark.parametrize("bad", ["t.me/c/42", "t.me/c/notanid/9", "https://t.me.invalid/name/1",
                                 "t.me/name/0", "t.me/name/33?comment=", "t.me/joinchat/invite"])
def test_invalid_post_link(bad):
    with pytest.raises(ValueError):
        parse_telegram_post_link(bad)


class Client(_FakeTgClientForUpload):
    def __init__(self, staging):
        super().__init__(staging)
        output = BytesIO()
        Image.new("RGB", (20, 20), "blue").save(output, "JPEG")
        self.data = output.getvalue()
        self.messages = {}
        self.downloads = []
        self.windows = 0
        self.leases = 0

    def add(self, mid, group=None, peer=CHANNEL, parent=None):
        msg = _make_doc_msg(mid, len(self.data))
        msg.chat_id, msg.grouped_id, msg.raw_text = peer, group, "#Album"
        msg.reply_to = SimpleNamespace(reply_to_msg_id=parent) if parent else None
        self.messages[peer, mid] = msg
        return msg

    @asynccontextmanager
    async def acquire(self):
        self.leases += 1
        yield self

    async def get_entity(self, peer):
        if peer == "inaccessible":
            raise ValueError("No access to channel")
        assert peer in ("channel", CHANNEL)
        return SimpleNamespace(id=1234567890, username="channel")

    async def get_messages(self, entity, ids):
        chat = DISCUSSION if entity == DISCUSSION else CHANNEL
        if isinstance(ids, list):
            self.windows += 1
            return [self.messages.get((chat, mid)) for mid in reversed(ids)]
        return self.messages.get((chat, ids))

    async def __call__(self, request):
        assert isinstance(request, functions.messages.GetDiscussionMessageRequest)
        assert request.msg_id == 89
        return SimpleNamespace(messages=[SimpleNamespace(id=32, chat_id=DISCUSSION)])

    async def download_media(self, msg, file, progress_callback):
        self.downloads.append((msg.chat_id, msg.id))
        path = Path(file + ".jpg")
        path.write_bytes(self.data)
        progress_callback(len(self.data), len(self.data))
        return str(path)


@pytest.fixture
def job(tmp_path):
    logs = []
    ctx = _make_ctx(tmp_path, logs, {"channel_id": CHANNEL, "last_msg_id": 1234})
    ctx.settings = replace(ctx.settings, disk_guard_min_free_gb=15)
    ctx.destination = "local"
    ctx.staging_dir.mkdir(parents=True)
    ctx.archive_dir.mkdir(parents=True)
    ctx.db.upsert_telegram_channel(CHANNEL, last_msg_id=27, title="Original")
    before = ctx.db.get_telegram_channel(CHANNEL)
    ctx.tg_manager = client = Client(ctx.staging_dir)
    ctx.emit_progress = AsyncMock()
    ctx.save_checkpoint = AsyncMock()

    async def run(links, **kwargs):
        params = {"action": "download_links", "links": links, **kwargs}
        return await TelegramProvider().run_job(ctx, params, None)

    yield ctx, client, run, logs
    assert ctx.db.get_telegram_channel(CHANNEL) == before
    assert ctx.db.get_telegram_channel(DISCUSSION) is None
    assert ctx.checkpoint == {"channel_id": CHANNEL, "last_msg_id": 1234}
    ctx.save_checkpoint.assert_not_awaited()


@pytest.mark.asyncio
async def test_album_dedup_mixed_errors_and_repeat(job):
    ctx, client, run, logs = job
    for i in (88, 89, 91):
        client.add(i, group=5)
    client.add(90, group=6)
    client.add(77).document = None
    links = ["bad", "t.me/inaccessible/12", "t.me/channel/77", "t.me/channel/1",
             "t.me/s/channel/89", "https://t.me/c/1234567890/88"]
    assert await run("\n".join(links)) == []
    assert client.leases == client.windows == 1
    assert sorted(client.downloads) == [(CHANNEL, i) for i in (88, 89, 91)]
    assert ctx.db.get_archived_telegram_msg_keys(CHANNEL) == set(client.downloads)
    item, = ctx.db.search_sets()["items"]
    assert item["total_files"] == 3 and len(item["thumbs"]) == 3
    assert ctx.settings.index_csv_path.exists()
    assert ctx.emit_progress.await_args.args[0]["links_failed"] == 4
    assert all(any(phrase in line for line in logs) for phrase in (
        "Link 1/6", "No access", "No downloadable", "deleted", "duplicate album",
    ))
    await run(["t.me/channel/89"])
    assert len(client.downloads) == 3 and any("Already archived" in line for line in logs)


@pytest.mark.asyncio
async def test_single_overrides_and_partial_album(job):
    ctx, client, run, _ = job
    for mid in (88, 89, 90):
        client.add(mid, group=5, parent=12)
    await run("t.me/channel/12/89?single")
    await run("t.me/c/1234567890/12/90", include_album=False)
    assert client.windows == 0
    await run("t.me/channel/12/89")
    assert client.downloads == [(CHANNEL, i) for i in (89, 90, 88)]
    assert len(ctx.db.get_archived_telegram_msg_keys(CHANNEL)) == 3


@pytest.mark.asyncio
async def test_comment_download_uses_discussion_peer_and_parent_link(job):
    ctx, client, run, logs = job
    client.add(89).document = None
    client.add(45)  # Same number in the broadcast channel must not be downloaded.
    client.add(45, peer=DISCUSSION, parent=32)
    client.add(46, peer=DISCUSSION, parent=33)
    await run(["t.me/channel/89?comment=46", "t.me/channel/89?comment=45"])
    assert any("does not belong" in line for line in logs)
    assert client.downloads == [(DISCUSSION, 45)]
    assert ctx.db.get_archived_telegram_msg_keys(CHANNEL) == {(DISCUSSION, 45)}
    item, = ctx.db.search_sets()["items"]
    assert item["source_post_url"] == "https://t.me/channel/89?comment=45"
    assert item["parts"][0]["parent_msg_id"] == 89


@pytest.mark.asyncio
async def test_pack_and_mirror_share_the_original_lease(job, monkeypatch):
    ctx, client, run, _ = job
    ctx.destination = "telegram"
    ctx.upload_lock = asyncio.Lock()
    ctx.settings = replace(ctx.settings, mirror_backup_enabled=True, mirror_backup_channel="-1003456789012")
    client.add(89)
    mirror = AsyncMock()
    monkeypatch.setattr("app.archiver_core.auto_mirror_uploaded_volumes", mirror)
    await run("t.me/channel/89")
    assert client.leases == 1 and client.staging_was_empty_before_upload
    assert len(client.sent_files) == 1
    assert mirror.await_args.args[0] is client
    assert ctx.db.get_archived_telegram_msg_keys(CHANNEL) == {(CHANNEL, 89)}
    assert ctx.db.search_sets()["items"][0]["volumes"]


@pytest.mark.asyncio
async def test_bad_links_and_aborted_transfers_never_commit(job, monkeypatch):
    ctx, client, run, _ = job
    with pytest.raises(RuntimeError, match="No Telegram links"):
        await run("bad link")
    client.add(89)
    client.add(90)
    client.download_media = AsyncMock(side_effect=JobCancelledError())
    with pytest.raises(JobCancelledError):
        await run(["t.me/channel/89", "t.me/channel/90"])
    client.download_media = AsyncMock(return_value=None)
    monkeypatch.setattr("app.providers.telegram._DOWNLOAD_RETRY_DELAYS", (0, 0))
    with pytest.raises(RuntimeError, match="incomplete"):
        await run(["t.me/channel/89", "t.me/channel/90"])
    assert not ctx.db.get_archived_telegram_msg_keys(CHANNEL)


@pytest.mark.parametrize("layout,album", [("studio", True), ("classic", False)])
def test_links_form_queues_tg_lane(tmp_path, layout, album):
    with _browser(tmp_path) as (page, url):
        page.goto(url, wait_until="networkidle")
        page.click(f'[data-layout="{layout}"]')
        page.click('[data-tab-id="provider:telegram"]')
        field = page.locator("#param-telegram-links")
        page.wait_for_selector("#param-telegram-action")
        assert field.is_hidden()
        page.select_option("#param-telegram-action", "download_links")
        for width in (320, 390, 980):
            page.set_viewport_size({"width": width, "height": 844})
            for control in (field, page.locator("#param-telegram-action"), page.locator("form button[type=submit]:visible").first):
                box = control.bounding_box()
                assert box and 0 <= box["x"] < box["x"] + box["width"] <= width
        page.set_viewport_size({"width": 390, "height": 844})
        assert page.locator("#param-telegram-channel_id").is_hidden()
        assert page.locator("#tgRefreshDialogsBtn").is_hidden()
        toggle = page.get_by_label("Include full album", exact=True)
        assert toggle.is_checked()
        toggle.set_checked(album)
        links = "https://t.me/channel/89\nt.me/c/1234567890/90?single"
        field.fill(links)
        with page.expect_response(lambda r: r.url.endswith("/api/jobs") and r.request.method == "POST") as response:
            page.get_by_role("button", name="Queue Telegram Post Links").click()
        job = response.value.json()["job"]
        assert job["site_key"] == job["lane"] == "telegram"
        assert job["params"]["links"] == links and job["params"]["include_album"] is album
        assert job["params"]["action"] == "download_links" and "channel_id" not in job["params"]
        page.wait_for_selector(f'.job-card[data-job-id="{job["id"]}"]')
        assert "2 post links" in page.locator(f'.job-card[data-job-id="{job["id"]}"] .job-display-name').inner_text()


@pytest.mark.asyncio
async def test_split_album_retry_preserves_first_commit(job, monkeypatch):
    ctx, client, run, _ = job
    ctx.settings = replace(ctx.settings, wave_max_files=2)
    for mid in (42, 43, 44):
        client.add(mid, group=8)
    real_download = client.download_media

    async def interrupted(msg, **kw):
        if msg.id == 44:
            raise JobCancelledError()
        return await real_download(msg, **kw)

    monkeypatch.setattr(client, "download_media", interrupted)
    with pytest.raises(JobCancelledError):
        await run("t.me/channel/43")
    assert ctx.db.get_archived_telegram_msg_keys(CHANNEL) == {(CHANNEL, 42), (CHANNEL, 43)}
    monkeypatch.setattr(client, "download_media", real_download)
    await run("t.me/channel/43")
    assert sorted(client.downloads) == [(CHANNEL, i) for i in (42, 43, 44)]
    album, = ctx.db.search_sets()["items"]
    assert album["part_count"] == 2 and album["total_files"] == 3


@pytest.mark.asyncio
async def test_comment_retry_uses_discussion_even_without_message_chat_id(job, monkeypatch):
    ctx, client, run, _ = job
    client.add(89)
    comment = client.add(45, peer=DISCUSSION, parent=32)
    comment.chat_id = None
    real_download = client.download_media
    attempts = []

    async def interrupted(msg, **kw):
        attempts.append(msg)
        return None if len(attempts) == 1 else await real_download(msg, **kw)

    monkeypatch.setattr(client, "download_media", interrupted)
    monkeypatch.setattr("app.providers.telegram._DOWNLOAD_RETRY_DELAYS", (0, 0))
    await run("t.me/channel/89?comment=45")
    assert attempts == [comment, comment]
    assert ctx.db.get_archived_telegram_msg_keys(CHANNEL) == {(DISCUSSION, 45)}
