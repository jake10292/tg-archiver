"""Tests for thread-first Telegram syncing, noise/promo filtering, AI profiling, and creator normalization."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.crypto import CryptoManager
from app.db import Database, extract_tags_from_caption
from app.providers.base import JobContext
from app.providers.telegram import TelegramProvider
from app.server import create_app
from app.telegram_smart import (
    classify_telegram_message,
    cleanup_existing_creator_tags,
    extract_smart_creator_metadata,
    normalize_creators_with_ai_batch,
    sample_and_profile_channel,
)
from tests.test_auth_sessions import _make_auth_app
from tests.test_db_migration import _make_settings


class _FakeAIClient:
    def __init__(self, responses: list[Any] | None = None, fail: Exception | None = None) -> None:
        self.responses = list(responses or [])
        self.fail = fail
        self.calls: list[dict[str, str]] = []

    async def complete_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        image_base64_png: str | None = None,
        timeout_sec: float = 60.0,
    ) -> dict[str, Any]:
        self.calls.append({"system": system_prompt, "user": user_prompt})
        if self.fail is not None:
            raise self.fail
        if self.responses:
            nxt = self.responses.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt
        return {}


def _noop_sync_uploader_patch(monkeypatch: pytest.MonkeyPatch, sent_log: list[str]) -> None:
    async def fake_upload_with_watchdog(**kwargs):
        vol = kwargs["vol"]
        sent_log.append(vol.name)
        return SimpleNamespace(id=800 + len(sent_log)), kwargs["client"]

    async def fake_resolve_backup(*args, **kwargs):
        return args[0]

    monkeypatch.setattr("app.archiver_core.upload_volume_with_watchdog", fake_upload_with_watchdog)
    monkeypatch.setattr("app.archiver_core._resolve_backup_channel_entity", fake_resolve_backup)


def test_smart_noise_chatter_promo_and_tag_filtering() -> None:
    # Generic tags must never beat actual creator names/handles
    assert extract_tags_from_caption("#Stream #STUDIO123 #video #recording #outdoors #night")[0] == "#STUDIO123"
    assert extract_tags_from_caption("#archive #Z | 36 photos and 8 videos")[0] == "#Z"
    assert extract_tags_from_caption("#media #portrait #morning #city #gallery")[0] == ""
    assert extract_tags_from_caption("Creator: RiverStudio #city #portrait")[0] == "#RiverStudio"

    assert extract_tags_from_caption("#archive #gallery #photo")[0] == ""
    assert extract_tags_from_caption("Photographer: LakeStudio | Tags: #gallery #photo")[0] == "#LakeStudio"
    for caption in ("Access code: demo", "12 photos and 2 clips"):
        note = SimpleNamespace(id=3, raw_text=caption, photo=None, document=None)
        assert classify_telegram_message(note, is_comment=True)[0] == "keep"

    # Chatter / service / stickers / promo filtering
    assert classify_telegram_message(SimpleNamespace(id=1, action=object()), is_comment=True)[0] == "service"
    assert classify_telegram_message(SimpleNamespace(id=2, raw_text="6", photo=None, document=None), is_comment=True)[0] == "chatter"
    assert classify_telegram_message(SimpleNamespace(id=3, raw_text="great shot!", photo=None, document=None), is_comment=False)[0] == "chatter"
    assert classify_telegram_message(SimpleNamespace(id=4, raw_text="😭😭😭", photo=None, document=None), is_comment=True)[0] == "chatter"
    assert classify_telegram_message(
        SimpleNamespace(
            id=5,
            raw_text="",
            photo=None,
            document=SimpleNamespace(size=40_000, mime_type="application/x-tgsticker", attributes=[]),
        ),
        is_comment=True,
    )[0] == "sticker_or_reaction"
    assert classify_telegram_message(
        SimpleNamespace(
            id=6,
            raw_text="#crosspromo Follow our sponsors",
            photo=object(),
            document=None,
        ),
        is_comment=False,
    )[0] == "promo_ad"
    # Useful download link post and real media are kept
    assert classify_telegram_message(
        SimpleNamespace(id=7, raw_text="mega.nz/folder/ABC123#key", photo=None, document=None),
        is_comment=True,
    )[0] == "keep"
    assert classify_telegram_message(
        SimpleNamespace(id=8, raw_text="", photo=object(), document=None),
        is_comment=True,
    )[0] == "keep"

    # Uploader-only profile mode filters non-uploader member chatter images while keeping channel/uploader
    prof_strict = {"reply_filter_mode": "uploader_or_admin_only"}
    assert classify_telegram_message(
        SimpleNamespace(id=9, photo=object(), document=None, sender_id=999999, post=False),
        is_comment=True,
        channel_id=-1001000000005,
        profile=prof_strict,
    )[0] == "chatter"
    assert classify_telegram_message(
        SimpleNamespace(id=10, photo=object(), document=None, sender_id=-1001000000005, post=True),
        is_comment=True,
        channel_id=-1001000000005,
        profile=prof_strict,
    )[0] == "keep"


def test_thread_first_out_of_order_dedup_and_parent_creator_inheritance(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    t0 = datetime(2026, 12, 5, 10, 0, 0, tzinfo=timezone.utc)
    disc_chat_id = -100777888999

    parent_post = SimpleNamespace(
        id=100,
        chat_id=disc_chat_id,
        date=t0,
        raw_text="#media #RiverStudio #city",
        grouped_id=None,
        reply_to=None,
        replies=SimpleNamespace(comments=True, replies=4),
        photo=object(),
        document=None,
    )
    # Replies include noise ("6", service, sticker) + valid uncaptioned media (posted much later!)
    reply_chatter = SimpleNamespace(
        id=501,
        chat_id=disc_chat_id,
        date=t0 + timedelta(minutes=5),
        raw_text="6",
        grouped_id=None,
        reply_to=SimpleNamespace(reply_to_msg_id=100, reply_to_top_id=100),
        replies=None,
        photo=None,
        document=None,
    )
    reply_promo = SimpleNamespace(
        id=502,
        chat_id=disc_chat_id,
        date=t0 + timedelta(minutes=6),
        raw_text="Click below to verify your account",
        grouped_id=None,
        reply_to=SimpleNamespace(reply_to_msg_id=100, reply_to_top_id=100),
        replies=None,
        photo=None,
        document=None,
    )
    reply_media_1 = SimpleNamespace(
        id=503,
        chat_id=disc_chat_id,
        date=t0 + timedelta(days=7),
        raw_text="",  # No hashtags at all — must inherit #RiverStudio!
        grouped_id=None,
        reply_to=SimpleNamespace(reply_to_msg_id=100, reply_to_top_id=100),
        replies=None,
        photo=object(),
        document=None,
    )
    # Same reply message encountered weeks later in chronological discussion-group scan must be deduplicated!
    out_of_order_dup_in_feed = SimpleNamespace(
        id=503,
        chat_id=disc_chat_id,
        date=t0 + timedelta(days=7),
        raw_text="",
        grouped_id=None,
        reply_to=SimpleNamespace(reply_to_msg_id=100, reply_to_top_id=100),
        replies=None,
        photo=object(),
        document=None,
    )
    promo_main = SimpleNamespace(
        id=105,
        chat_id=disc_chat_id,
        date=t0 + timedelta(days=8),
        raw_text="#crosspromo Book an ad",
        grouped_id=None,
        reply_to=None,
        replies=None,
        photo=object(),
        document=None,
    )

    download_log: list[int] = []

    class _FakeThreadClient:
        async def get_input_entity(self, ch: int) -> int:
            return ch

        async def get_entity(self, ch: int) -> SimpleNamespace:
            return SimpleNamespace(id=ch, title="Discussion Thread Group", username="disc_grp")

        async def get_dialogs(self) -> list:
            return []

        async def iter_messages(self, entity: Any, min_id: int = 0, reverse: bool = True, reply_to: int | None = None, **kwargs):
            if reply_to == 100:
                for rm in (reply_chatter, reply_promo, reply_media_1):
                    yield rm
                return
            for m in (parent_post, out_of_order_dup_in_feed, promo_main):
                if m.id > min_id:
                    yield m

        async def download_media(self, msg: Any, file: str, progress_callback=None) -> str:
            download_log.append(int(msg.id))
            out = f"{file}.jpg"
            Path(out).write_bytes(b"FAKEJPEG" * 20)
            if progress_callback:
                progress_callback(160, 160)
            return out

    @asynccontextmanager
    async def _acq():
        yield _FakeThreadClient()

    fake_mgr = SimpleNamespace(acquire=_acq)
    logs: list[str] = []

    async def _log(line: str) -> None:
        logs.append(line)

    async def _noop(*_a, **_kw) -> None:
        return None

    async def _run() -> None:
        job_staging = cfg.staging_dir / "job_t1"
        job_archive = cfg.archive_dir / "job_t1"
        job_staging.mkdir(parents=True, exist_ok=True)
        job_archive.mkdir(parents=True, exist_ok=True)
        ctx = JobContext(
            job_id=1,
            settings=cfg,
            db=db,
            tg_manager=fake_mgr,  # type: ignore[arg-type]
            staging_dir=job_staging,
            archive_dir=job_archive,
            destination="local",
            mode="standard",
            log=_log,
            emit_progress=_noop,
            check_control=_noop,
        )
        await TelegramProvider().run_job(
            ctx,
            {"action": "sync_channel", "channel_id": disc_chat_id, "smart_ai_assist": False, "skip_promo_chatter": True},
            None,
        )

    asyncio.run(_run())

    # Downloaded msg 100 + msg 503 ONCE ONLY (chatter, promo, and out-of-order duplicate skipped!)
    assert sorted(download_log) == [100, 503]
    res = db.search_sets(limit=20)
    assert res["total"] == 1
    card = res["items"][0]
    assert card["creator_name"] == "#RiverStudio"
    assert len(card["parts"]) == 2
    assert all(p["creator_name"] == "#RiverStudio" for p in card["parts"])
    assert any("Thread #RiverStudio (msg 100):" in line and "chatter skipped" in line for line in logs)

    # Re-running sync with last_msg_id reset manually still skips already-archived msg 100 & 503 via SQLite dedup!
    db.upsert_telegram_channel(disc_chat_id, last_msg_id=0)
    download_log.clear()
    asyncio.run(_run())
    assert download_log == []


def test_huge_thread_mid_thread_batch_splitting_and_resume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = replace(
        _make_settings(tmp_path),
        max_batch_mb=1,
        wave_target_mb=1,
        wave_max_files=2,
        max_bundle_msgs=2,
    )
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    sent_vols: list[str] = []
    _noop_sync_uploader_patch(monkeypatch, sent_vols)

    ch_id = -1001000000005
    t0 = datetime(2026, 12, 5, 10, 0, 0, tzinfo=timezone.utc)
    parent = SimpleNamespace(
        id=200,
        chat_id=ch_id,
        date=t0,
        raw_text="#archive #NorthStar Thread Collection",
        grouped_id=None,
        reply_to=None,
        replies=SimpleNamespace(comments=True, replies=4),
        photo=None,
        document=SimpleNamespace(size=700_000),
    )
    replies = [
        SimpleNamespace(
            id=1000 + i,
            chat_id=ch_id,
            date=t0 + timedelta(minutes=i),
            raw_text="",
            grouped_id=None,
            reply_to=SimpleNamespace(reply_to_msg_id=200, reply_to_top_id=200),
            replies=None,
            photo=None,
            document=SimpleNamespace(size=700_000),
        )
        for i in range(1, 5)
    ]

    downloads_seen: list[int] = []
    fail_on_id = {1003}

    class _SplittingClient:
        async def get_input_entity(self, ch: int) -> int:
            return ch

        async def get_entity(self, ch: int) -> SimpleNamespace:
            return SimpleNamespace(id=ch, title="Huge Thread Channel")

        async def get_dialogs(self) -> list:
            return []

        async def iter_messages(self, entity: Any, min_id: int = 0, reverse: bool = True, reply_to: int | None = None, **kwargs):
            if reply_to == 200:
                for rm in replies:
                    yield rm
                return
            if parent.id > min_id:
                yield parent

        async def download_media(self, msg: Any, file: str, progress_callback=None) -> str:
            if msg.id in fail_on_id:
                raise RuntimeError("Simulated mid-thread interruption")
            downloads_seen.append(int(msg.id))
            out = f"{file}.bin"
            Path(out).write_bytes(b"B" * msg.document.size)
            if progress_callback:
                progress_callback(msg.document.size, msg.document.size)
            return out

    @asynccontextmanager
    async def _acq():
        yield _SplittingClient()

    fake_mgr = SimpleNamespace(acquire=_acq)

    async def _noop(*_a, **_kw) -> None:
        return None

    async def _run_job() -> None:
        job_staging = cfg.staging_dir / "job_split"
        job_archive = cfg.archive_dir / "job_split"
        job_staging.mkdir(parents=True, exist_ok=True)
        job_archive.mkdir(parents=True, exist_ok=True)
        ctx = JobContext(
            job_id=2,
            settings=cfg,
            db=db,
            tg_manager=fake_mgr,  # type: ignore[arg-type]
            staging_dir=job_staging,
            archive_dir=job_archive,
            destination="telegram",
            mode="standard",
            log=_noop,
            emit_progress=_noop,
            check_control=_noop,
        )
        await TelegramProvider().run_job(ctx, {"action": "sync_channel", "channel_id": ch_id, "smart_ai_assist": False}, None)

    # Run 1: First batch commits parent (200) + early replies cleanly mid-thread while crashing on reply 1003!
    # Wait: _download_single swallows regular Exception on 1 message; use OSError/CancelledError check_control to simulate hard cancel after Batch #1!
    fail_on_id.clear()
    cancel_after_batch_1 = {"armed": True}
    batches_committed = {"n": 0}

    async def _check_cancel_after_first_batch() -> None:
        cur_batches = db.stats()["batches"]
        if cancel_after_batch_1["armed"] and cur_batches >= 1 and len(downloads_seen) >= 3:
            raise asyncio.CancelledError("Cancelled mid-thread after Batch #1")

    async def _run_cancelable() -> None:
        job_staging = cfg.staging_dir / "job_split"
        job_archive = cfg.archive_dir / "job_split"
        job_staging.mkdir(parents=True, exist_ok=True)
        job_archive.mkdir(parents=True, exist_ok=True)
        ctx = JobContext(
            job_id=2,
            settings=cfg,
            db=db,
            tg_manager=fake_mgr,  # type: ignore[arg-type]
            staging_dir=job_staging,
            archive_dir=job_archive,
            destination="telegram",
            mode="standard",
            log=_noop,
            emit_progress=_noop,
            check_control=_check_cancel_after_first_batch,
        )
        await TelegramProvider().run_job(ctx, {"action": "sync_channel", "channel_id": ch_id, "smart_ai_assist": False}, None)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(_run_cancelable())

    # Batch #1 already committed mid-thread, and last_msg_id stayed < 200 so thread isn't skipped!
    assert len(sent_vols) >= 1
    assert db.get_telegram_channel(ch_id)["last_msg_id"] == 0
    first_run_archived = set(downloads_seen)
    assert 200 in first_run_archived

    # Run 2: Resume cleanly without re-downloading Batch #1's messages!
    cancel_after_batch_1["armed"] = False
    downloads_seen.clear()
    asyncio.run(_run_job())

    assert not (set(downloads_seen) & first_run_archived)
    assert set(downloads_seen) | first_run_archived == {200, 1001, 1002, 1003, 1004}
    assert db.get_telegram_channel(ch_id)["last_msg_id"] == 200

    # All parts across multiple batches belong cleanly under #NorthStar!
    res = db.search_sets(limit=20)
    assert res["total"] == 1
    card = res["items"][0]
    assert card["creator_name"] == "#NorthStar"
    assert len(card["batch_nums"]) >= 2
    assert all(p["creator_name"] == "#NorthStar" for p in card["parts"])


def test_ai_channel_profiler_caching_fallback_and_batched_normalization(tmp_path: Path) -> None:
    settings, app = _make_auth_app(tmp_path)
    db: Database = app.state.db
    ch_id = -100555666777

    # 1. Profiler saves structured profile to telegram_channels & caches it
    fake_ai = _FakeAIClient(
        responses=[
            {
                "channel_pattern": "catalog_with_comments",
                "media_location": "channel_or_admin_replies",
                "reply_filter_mode": "uploader_or_admin_only",
                "caption_at_end": True,
                "creator_conventions": "Platform tag precedes creator handle.",
                "generic_tags": ["CustomTag"],
                "promo_keywords": ["Sponsored message"],
                "known_aliases": {"river": "#RiverStudio"},
                "summary": "Catalog posts with admin replies in discussion group.",
            }
        ]
    )

    sample_posts = [
        SimpleNamespace(
            id=10,
            raw_text="#media #GreenStudio",
            photo=object(),
            document=None,
            replies=SimpleNamespace(comments=True, replies=2),
            reply_to=None,
        )
    ]
    sample_replies = [
        SimpleNamespace(id=90, photo=object(), document=None, sender_id=ch_id, post=True, raw_text="extra"),
    ]

    class _ProfileClient:
        async def get_input_entity(self, ch: int) -> int:
            return ch

        async def get_entity(self, ch: int) -> SimpleNamespace:
            return SimpleNamespace(id=ch, title="Profiled Channel", username="profchan")

        async def iter_messages(self, entity: Any, reply_to: int | None = None, **kwargs):
            for item in (sample_replies if reply_to else sample_posts):
                yield item

    prof = asyncio.run(
        sample_and_profile_channel(
            _ProfileClient(),
            ch_id,
            ch_id,
            db=db,
            settings=settings,
            title="Profiled Channel",
            ai_client=fake_ai,  # type: ignore[arg-type]
        )
    )
    assert prof["channel_pattern"] == "catalog_with_comments"
    assert prof["source"] == "ai"
    assert len(fake_ai.calls) == 1
    ch_row = db.get_telegram_channel(ch_id)
    assert ch_row is not None
    assert ch_row["ai_profile"]["reply_filter_mode"] == "uploader_or_admin_only"
    assert extract_smart_creator_metadata("#CustomTag #RealName", profile=ch_row["ai_profile"])["creator_name"] == "#RealName"

    # 2. Fallback cleanly when AI errors (never raises / crashes)
    err_ai = _FakeAIClient(fail=RuntimeError("429 Quota Exceeded"))
    fb_prof = asyncio.run(
        sample_and_profile_channel(
            _ProfileClient(),
            -100999111222,
            -100999111222,
            db=db,
            settings=settings,
            ai_client=err_ai,  # type: ignore[arg-type]
        )
    )
    assert fb_prof["source"] == "deterministic_fallback"
    assert fb_prof["channel_pattern"] == "catalog_with_comments"

    # 3. Batched AI creator normalization ignores generic tags even if AI echoes one & normalizes aliases
    batch_ai = _FakeAIClient(
        responses=[
            {
                "items": [
                    {"index": 0, "creator_name": "#RiverStudio", "extra_tags": ["#city"], "is_promo": False},
                    {"index": 1, "creator_name": "#portrait", "extra_tags": [], "is_promo": False},  # Rejected as generic!
                ]
            }
        ]
    )
    norm = asyncio.run(
        normalize_creators_with_ai_batch(
            [
                {"key": "a", "caption": "river Lake Collection", "all_tags": "#gallery #portrait"},
                {"key": "b", "caption": "sample photo", "all_tags": "#portrait"},
            ],
            settings=settings,
            db=db,
            ai_client=batch_ai,  # type: ignore[arg-type]
            known_creators=["#RiverStudio"],
        )
    )
    assert norm["a"]["creator_name"] == "#RiverStudio"
    assert norm["b"]["creator_name"] == ""

    # 4. API endpoints: /api/normalize-creators (dry-run & apply) and /api/telegram/channels/{id}/analyze
    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 1, "backup_0001", source_site="telegram", source_channel_id=ch_id)
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, first_msg_id, last_msg_id,
                file_count, folder_name, caption, creator_name, all_tags, set_group_key, created_at
            ) VALUES (?, 'telegram', ?, 1, 1, 2, 'polluted_1', '#Stream #STUDIO123 #video', '#Stream', '#Stream #STUDIO123 #video', 'g:1', '2026-12-01T00:00:00Z')
            """,
            (b1, ch_id),
        )

    res_cleanup = asyncio.run(
        cleanup_existing_creator_tags(settings, db, dry_run=False, use_ai=False)
    )
    assert res_cleanup["updated"] == 1
    assert db.search_sets(limit=10)["items"][0]["creator_name"] == "#STUDIO123"

    @asynccontextmanager
    async def _prof_acq():
        yield _ProfileClient()

    app2 = create_app(
        settings=settings,
        db=db,
        tg_manager=SimpleNamespace(acquire=_prof_acq),  # type: ignore[arg-type]
        ai_client=fake_ai,  # type: ignore[arg-type]
        start_worker=False,
    )
    fake_ai.responses.append(
        {
            "channel_pattern": "discussion_group",
            "media_location": "mixed",
            "reply_filter_mode": "all_media",
            "caption_at_end": False,
            "creator_conventions": "Thread groups by creator handle.",
            "generic_tags": ["CustomTag2"],
            "promo_keywords": [],
            "known_aliases": {},
            "summary": "Discussion threads grouped by creator.",
        }
    )

    with TestClient(app, base_url="https://app.example.test") as client:
        assert client.post("/api/normalize-creators", json={"dry_run": True}).status_code == 401
        assert client.post(f"/api/telegram/channels/{ch_id}/analyze").status_code == 401
        r_login = client.post(
            "/login",
            data={"username": "fixture-user", "password": "fixture-password"},
            follow_redirects=False,
        )
        assert r_login.status_code in {302, 303}

        r_norm = client.post("/api/normalize-creators", json={"dry_run": True, "use_ai": False})
        assert r_norm.status_code == 200
        assert r_norm.json()["scanned"] >= 1

        r_up = client.post(
            "/api/telegram/channels",
            json={
                "channel_id": ch_id,
                "title": "Profiled Channel",
                "smart_ai_assist": True,
                "skip_promo_chatter": False,
            },
        )
        assert r_up.status_code == 200
        assert r_up.json()["channel"]["skip_promo_chatter"] == 0

    with TestClient(app2, base_url="https://app.example.test") as client2:
        r_login2 = client2.post(
            "/login",
            data={"username": "fixture-user", "password": "fixture-password"},
            follow_redirects=False,
        )
        assert r_login2.status_code in {302, 303}
        r_an = client2.post(f"/api/telegram/channels/{ch_id}/analyze", json={"use_ai": True})
        assert r_an.status_code == 200
        assert r_an.json()["profile"]["channel_pattern"] == "discussion_group"
        assert r_an.json()["channel"]["ai_profile"]["channel_pattern"] == "discussion_group"
