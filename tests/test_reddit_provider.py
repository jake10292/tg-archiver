"""Tests for Reddit submitted.json pagination, 429 backoff, media extraction, UI."""

from __future__ import annotations

import json
import socket
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn

from app.archiver_core import pack_upload_and_record, save_local_bundles
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import JobContext
from app.providers.reddit import (
    ARCTIC_SHIFT_SEARCH_URL,
    REDDIT_NEW_ARCHIVE_STOP_STREAK,
    RedditProvider,
    extract_reddit_post_media,
    normalize_reddit_target,
    rewrite_preview_to_ireddit,
)
from app.server import create_app
from tests.test_pass2_ui_studio_and_classic import _DummyTgManager, _make_settings


def _make_ctx(tmp_path: Path, logs: list[str], ckpt: dict[str, Any] | None = None) -> JobContext:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    state_ckpt = dict(ckpt or {})

    async def _log(msg: str) -> None:
        logs.append(msg)

    async def _prog(_p: dict[str, Any]) -> None:
        return None

    async def _ctrl() -> None:
        return None

    async def _save_ckpt(updates: dict[str, Any]) -> dict[str, Any]:
        state_ckpt.update(updates)
        return dict(state_ckpt)

    return JobContext(
        job_id=78,
        settings=settings,
        db=db,
        tg_manager=_DummyTgManager(),
        staging_dir=settings.staging_dir / "job_78",
        archive_dir=settings.archive_dir / "job_78",
        destination="telegram",
        mode="standard",
        log=_log,
        emit_progress=_prog,
        check_control=_ctrl,
        checkpoint=state_ckpt,
        save_checkpoint=_save_ckpt,
    )


def test_normalize_reddit_target_uses_submitted_json_for_users() -> None:
    url1, label1 = normalize_reddit_target("https://www.reddit.com/user/Example-Artist/", "new", "week")
    assert url1 == "https://www.reddit.com/user/Example-Artist/submitted.json?sort=new"
    assert label1 == "Example-Artist"

    url2, label2 = normalize_reddit_target("u/Example-Artist", "top", "month")
    assert url2 == "https://www.reddit.com/user/Example-Artist/submitted.json?sort=top&t=month"
    assert label2 == "Example-Artist"

    url3, label3 = normalize_reddit_target("https://old.reddit.com/u/AliceArt/overview/", "hot", "week")
    assert url3 == "https://www.reddit.com/user/AliceArt/submitted.json?sort=hot"
    assert label3 == "AliceArt"

    # Existing subreddit format stays preserved
    assert normalize_reddit_target("r/photography", "top", "month") == (
        "https://www.reddit.com/r/photography/top.json?t=month",
        "photography",
    )


def test_media_extraction_variants() -> None:

    direct_img = {
        "id": "p1",
        "permalink": "/r/photography/comments/p1/img/",
        "url_overridden_by_dest": "https://i.redd.it/photo1.jpg",
        "score": 10,
    }
    res_img = extract_reddit_post_media(direct_img)
    assert res_img["direct_media"] == ["https://i.redd.it/photo1.jpg"]

    gallery_post = {
        "id": "p2",
        "is_gallery": True,
        "permalink": "/r/photography/comments/p2/gal/",
        "url": "https://www.reddit.com/gallery/p2",
        "gallery_data": {"items": [{"media_id": "m1"}, {"media_id": "m2"}, {"media_id": "bad"}]},
        "media_metadata": {
            "m1": {"status": "valid", "s": {"u": "https://preview.redd.it/1.jpg?width=1000&amp;s=abc"}},
            "m2": {"status": "valid", "s": {"gif": "https://i.redd.it/2.gif"}},
            "bad": {"status": "failed", "s": {"u": "https://preview.redd.it/skip.jpg"}},
        },
        "score": 20,
    }
    res_gal = extract_reddit_post_media(gallery_post)
    assert res_gal["direct_media"] == [
        "https://i.redd.it/m1.jpg",
        "https://i.redd.it/2.gif",
    ]
    assert res_gal["direct_media_fallbacks"] == {
        "https://i.redd.it/m1.jpg": "https://preview.redd.it/1.jpg?width=1000&s=abc"
    }

    native_vid = {
        "id": "p3",
        "is_video": True,
        "permalink": "/r/photography/comments/p3/vid/",
        "url_overridden_by_dest": "https://v.redd.it/xyz123",
    }
    assert extract_reddit_post_media(native_vid)["video_post_urls"] == [
        "https://www.reddit.com/r/photography/comments/p3/vid/"
    ]

    # Crosspost pointing to a gallery
    gal_crosspost = {
        "id": "p7",
        "permalink": "/r/other/comments/p7/xpg/",
        "crosspost_parent_list": [gallery_post],
    }
    assert extract_reddit_post_media(gal_crosspost)["direct_media"] == [
        "https://i.redd.it/m1.jpg",
        "https://i.redd.it/2.gif",
    ]

    # Unsupported external domain tracked cleanly
    ext_post = {
        "id": "p8",
        "permalink": "/r/photography/comments/p8/ext/",
        "url_overridden_by_dest": "https://linktr.ee/someone",
    }
    res_ext = extract_reddit_post_media(ext_post)
    assert res_ext["skipped_domain"] == "linktr.ee"


@pytest.mark.asyncio
async def test_reddit_multipage_cursor_429_backoff(tmp_path: Path) -> None:
    seen_requests: list[tuple[str, dict[str, str]]] = []
    sleeps: list[float] = []
    calls_429 = [0]

    page1 = {
        "data": {
            "after": "t3_page1end",
            "children": [
                {
                    "data": {
                        "name": "t3_1",
                        "id": "1",
                        "score": 100,
                        "permalink": "/r/photography/comments/1/img1/",
                        "url_overridden_by_dest": "https://i.redd.it/img1.jpg",
                    }
                },
                {
                    "data": {
                        "name": "t3_3",
                        "id": "3",
                        "score": 50,
                        "is_gallery": True,
                        "permalink": "/r/photography/comments/3/gal/",
                        "gallery_data": {"items": [{"media_id": "g1"}, {"media_id": "g2"}]},
                        "media_metadata": {
                            "g1": {"status": "valid", "s": {"u": "https://i.redd.it/g1.png"}},
                            "g2": {"status": "valid", "s": {"u": "https://i.redd.it/g2.png"}},
                        },
                    }
                },
            ],
        }
    }
    page2 = {
        "data": {
            "after": None,
            "children": [
                {
                    "data": {
                        "name": "t3_6",
                        "id": "6",
                        "score": 90,
                        "permalink": "/r/photography/comments/6/imgur/",
                        "url_overridden_by_dest": "https://imgur.com/a/abc123",
                    }
                },
                {
                    "data": {
                        "name": "t3_7",
                        "id": "7",
                        "score": 15,
                        "permalink": "/r/photography/comments/7/newsletter/",
                        "url_overridden_by_dest": "https://newsletter.example/someuser",
                    }
                },
            ],
        }
    }

    def _handler(request: httpx.Request) -> httpx.Response:
        q = dict(request.url.params)
        seen_requests.append((str(request.url.path), q))
        if q.get("after") == "t3_page1end":
            if calls_429[0] == 0:
                calls_429[0] += 1
                return httpx.Response(
                    429,
                    headers={"Retry-After": "3", "X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": "3"},
                    json={"error": "rate_limited"},
                )
            return httpx.Response(
                200,
                headers={"X-Ratelimit-Remaining": "50", "X-Ratelimit-Reset": "10"},
                json=page2,
            )
        return httpx.Response(
            200,
            headers={"X-Ratelimit-Remaining": "1", "X-Ratelimit-Reset": "2"},
            json=page1,
        )

    async def _fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    async def _run_case() -> tuple[list[str], list[str], list[str], list[str], dict[str, Any]]:
        seen_requests.clear()
        sleeps.clear()
        calls_429[0] = 0
        logs: list[str] = []
        direct_got: list[str] = []
        gdl_got: list[str] = []
        yt_got: list[str] = []

        async def _fake_direct(*, urls, dest_dir, **_kw):
            direct_got.extend(urls)
            for i, _u in enumerate(urls, start=1):
                (dest_dir / f"d_{i}.jpg").write_bytes(b"img")
            return len(urls)

        async def _fake_gdl(*, urls, dest_dir, **_kw):
            gdl_got.extend(urls)
            for i, _u in enumerate(urls, start=1):
                (dest_dir / f"g_{i}.jpg").write_bytes(b"gal")
            return 0

        async def _fake_yt(*, urls, dest_dir, **_kw):
            yt_got.extend(urls)
            for i, _u in enumerate(urls, start=1):
                (dest_dir / f"v_{i}.mp4").write_bytes(b"vid")
            return 0

        provider = RedditProvider(
            http_client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(_handler), **kw),
            sleep_fn=_fake_sleep,
            direct_downloader=_fake_direct,
            gallery_dl_runner=_fake_gdl,
            yt_dlp_runner=_fake_yt,
            rate_backoff_base_sec=1.0,
        )
        ctx = _make_ctx(tmp_path / "listing", logs)
        bundles = await provider.run_job(
            ctx,
            {
                "targets": "https://www.reddit.com/user/Example-Artist/",
                "sort": "new",
                "time_filter": "week",
                "media_filter": "all",
                "max_items": 0,
                "max_pages": 0,
                "request_delay_sec": 0.5,
            },
            creds=None,
        )
        assert len(bundles) == 1
        assert seen_requests[0][0] == "/user/Example-Artist/submitted.json"
        assert seen_requests[0][1]["limit"] == "100"
        assert seen_requests[0][1]["raw_json"] == "1"
        assert seen_requests[0][1]["sort"] == "new"
        # Page 2 retried cleanly after 429
        assert len(seen_requests) == 3
        assert seen_requests[1][1]["after"] == "t3_page1end"
        assert seen_requests[2][1]["after"] == "t3_page1end"
        return direct_got, gdl_got, yt_got, logs, ctx.checkpoint

    direct_no, gdl_no, yt_no, logs_no, ckpt_no = await _run_case()
    assert direct_no == [
        "https://i.redd.it/img1.jpg",
        "https://i.redd.it/g1.png",
        "https://i.redd.it/g2.png",
    ]
    assert gdl_no == ["https://imgur.com/a/abc123"]
    assert yt_no == []
    joined_no = "\n".join(logs_no)
    assert "HTTP 429" in joined_no
    assert "Rate limit remaining=1" in joined_no
    assert "Page 1: fetched 2 posts (after=t3_page1end" in joined_no
    assert "Page 2: fetched 2 posts (after=none" in joined_no
    assert "newsletter.example" in joined_no

@pytest.mark.asyncio
async def test_reddit_rerun_skips_archived_table_and_legacy_rows_and_counts_new_items(tmp_path: Path) -> None:
    logs: list[str] = []
    ctx = _make_ctx(tmp_path, logs)

    # 1. Seed archived_reddit_posts (with t3_ prefix normalized on write)
    ctx.db.record_reddit_archived(
        ["t3_old1"],
        target_key="reddit:alice:old",
        author="Alice",
        subreddit="photography",
        source_url="https://www.reddit.com/r/photography/comments/old1/",
    )

    # 2. Seed legacy archive_sets + archive_set_thumbs rows matching a legacy listing format
    with ctx.db.connect() as conn:
        b_id = ctx.db.get_or_create_batch(conn, 10, "backup_0010", source_site="reddit")
        cur = conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, folder_name, caption, creator_name, all_tags,
                set_group_key, search_tokens, created_at
            ) VALUES (?, 'reddit', '2026-12-18_Alice_reddit_legacy99', 'Reddit /comments/legpost1/',
                      '#Alice', '#Alice #reddit', 'reddit:alice:20261218', 'alice reddit', '2026-12-18T00:00:00Z')
            """,
            (b_id,),
        )
        set_id = int(cur.lastrowid)
        conn.execute(
            "INSERT INTO archive_set_thumbs(set_id, seq_index, relpath, media_type, filename, size_bytes, created_at) VALUES (?, 1, 't/1.webp', 'image', '001_samplepic0001.jpeg', 100, '2026-12-18T00:00:00Z')",
            (set_id,),
        )
        conn.execute(
            "INSERT INTO archive_set_thumbs(set_id, seq_index, relpath, media_type, filename, size_bytes, created_at) VALUES (?, 2, 't/2.webp', 'video', 'Mountain Trail_sampleclip.mp4', 100, '2026-12-18T00:00:00Z')",
            (set_id,),
        )

    assert "old1" in ctx.db.get_archived_reddit_ids()
    assert "legpost1" in ctx.db.get_archived_reddit_ids()

    page1 = {
        "data": {
            "after": None,
            "children": [
                # Skipped: in archived_reddit_posts
                {"data": {"name": "t3_old1", "id": "old1", "score": 50, "author": "Alice", "subreddit": "photography", "url_overridden_by_dest": "https://i.redd.it/old1photo0000.jpg"}},
                # Skipped: post ID recovered from legacy archive_sets caption (/comments/legpost1/)
                {"data": {"name": "t3_legpost1", "id": "legpost1", "score": 50, "author": "Alice", "subreddit": "photography", "url_overridden_by_dest": "https://i.redd.it/legpost1pic00.jpg"}},
                # Skipped: i.redd.it filename recovered from legacy archive_set_thumbs
                {"data": {"name": "t3_legimg", "id": "legimg", "score": 50, "author": "Alice", "subreddit": "photography", "url_overridden_by_dest": "https://i.redd.it/samplepic0001.jpeg"}},
                # New #1 (must be downloaded!)
                {"data": {"name": "t3_new1", "id": "new1", "score": 50, "author": "Alice", "subreddit": "photography", "permalink": "/r/photography/comments/new1/", "url_overridden_by_dest": "https://i.redd.it/brandnew00001.jpg"}},
                # New #2 (must NOT be downloaded when max_items=1!)
                {"data": {"name": "t3_new2", "id": "new2", "score": 50, "author": "Alice", "subreddit": "photography", "permalink": "/r/photography/comments/new2/", "url_overridden_by_dest": "https://i.redd.it/brandnew00002.jpg"}},
            ],
        }
    }

    seen_limits: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_limits.append(request.url.params.get("limit", ""))
        return httpx.Response(200, json=page1)

    got_direct: list[str] = []

    async def _fake_direct(*, urls, dest_dir, **_kw):
        got_direct.extend(urls)
        for i, _u in enumerate(urls, start=1):
            (dest_dir / f"{i:03d}_brandnew.jpg").write_bytes(b"img")
        return len(urls)

    provider = RedditProvider(
        http_client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(_handler), **kw),
        sleep_fn=lambda _s: __import__("asyncio").sleep(0),
        direct_downloader=_fake_direct,
    )
    bundles = await provider.run_job(
        ctx,
        {"targets": "u/Alice", "sort": "new", "max_items": 1, "request_delay_sec": 0},
        creds=None,
    )
    assert seen_limits == ["100"]  # full page fetched even with max_items=1
    assert got_direct == ["https://i.redd.it/brandnew00001.jpg"]
    assert len(bundles) == 1
    assert bundles[0].archived_external_ids == ["new1"]
    assert bundles[0].archived_external_meta["new1"]["author"] == "Alice"
    assert bundles[0].archived_external_meta["new1"]["subreddit"] == "photography"
    assert "Skipped 3 already-archived post(s); downloading 1 new post(s)..." in "\n".join(logs)

    # Not yet committed before save/upload!
    assert "new1" not in ctx.db.get_archived_reddit_ids()

    # Commit via save_local_bundles -> now atomically recorded!
    save_local_bundles(settings=ctx.settings, db=ctx.db, bundles=bundles)
    assert "new1" in ctx.db.get_archived_reddit_ids()
    assert "new2" not in ctx.db.get_archived_reddit_ids()


@pytest.mark.asyncio
async def test_reddit_pinned_posts_do_not_stop_new_pagination_and_streak_stops_correctly(tmp_path: Path) -> None:
    # Seed 2 pinned + REDDIT_NEW_ARCHIVE_STOP_STREAK non-pinned archived posts
    logs: list[str] = []
    ctx = _make_ctx(tmp_path, logs)
    archived = [f"pin{i}" for i in range(1, 13)] + [f"arch{i}" for i in range(1, REDDIT_NEW_ARCHIVE_STOP_STREAK + 2)]
    ctx.db.record_reddit_archived(archived, target_key="reddit:alice:seed")

    # Page 1: 12 pinned archived posts (more than streak limit!), followed by 1 NEW unpinned post!
    p1_children = [
        {"data": {"name": f"t3_pin{i}", "id": f"pin{i}", "stickied": True, "score": 100, "url_overridden_by_dest": f"https://i.redd.it/pin{i}.jpg"}}
        for i in range(1, 13)
    ]
    p1_children.append(
        {"data": {"name": "t3_fresh1", "id": "fresh1", "stickied": False, "score": 50, "url_overridden_by_dest": "https://i.redd.it/fresh1.jpg"}}
    )
    # Page 2: streak of non-pinned archived posts -> stops early on sort=new!
    p2_children = [
        {"data": {"name": f"t3_arch{i}", "id": f"arch{i}", "stickied": False, "score": 50, "url_overridden_by_dest": f"https://i.redd.it/arch{i}.jpg"}}
        for i in range(1, REDDIT_NEW_ARCHIVE_STOP_STREAK + 2)
    ]
    # Page 3: should NOT be fetched on sort=new, MUST be fetched on sort=hot!
    p3_children = [
        {"data": {"name": "t3_deepnew", "id": "deepnew", "stickied": False, "score": 50, "url_overridden_by_dest": "https://i.redd.it/deepnew.jpg"}}
    ]

    pages_hit: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        after = request.url.params.get("after", "")
        pages_hit.append(after or "p1")
        if not after:
            return httpx.Response(200, json={"data": {"after": "t3_p2", "children": p1_children}})
        if after == "t3_p2":
            return httpx.Response(200, json={"data": {"after": "t3_p3", "children": p2_children}})
        return httpx.Response(200, json={"data": {"after": None, "children": p3_children}})

    got_direct: list[str] = []

    async def _fake_direct(*, urls, dest_dir, **_kw):
        got_direct.extend(urls)
        for i, _u in enumerate(urls, start=1):
            (dest_dir / f"{i:03d}_f.jpg").write_bytes(b"img")
        return len(urls)

    provider = RedditProvider(
        http_client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(_handler), **kw),
        sleep_fn=lambda _s: __import__("asyncio").sleep(0),
        direct_downloader=_fake_direct,
    )

    # sort=new: pinned posts do NOT break before fresh1; page 2 streak stops before p3
    bundles_new = await provider.run_job(
        ctx,
        {"targets": "u/Alice", "sort": "new", "request_delay_sec": 0},
        creds=None,
    )
    assert pages_hit == ["p1", "t3_p2"]
    assert got_direct == ["https://i.redd.it/fresh1.jpg"]
    assert bundles_new[0].archived_external_ids == ["fresh1"]
    assert "Early-stopped pagination on sort=new" in "\n".join(logs)

    # sort=hot: MUST NOT early-stop on archived streak, so p3's deepnew is collected
    pages_hit.clear()
    got_direct.clear()
    logs.clear()
    ctx.checkpoint.clear()
    bundles_hot = await provider.run_job(
        ctx,
        {"targets": "u/Alice", "sort": "hot", "request_delay_sec": 0},
        creds=None,
    )
    assert pages_hit == ["p1", "t3_p2", "t3_p3"]
    assert got_direct == ["https://i.redd.it/fresh1.jpg", "https://i.redd.it/deepnew.jpg"]
    assert sorted(bundles_hot[0].archived_external_ids) == ["deepnew", "fresh1"]


@pytest.mark.asyncio
async def test_reddit_failed_upload_does_not_commit_post_ids(tmp_path: Path, monkeypatch) -> None:
    from tests.test_phase3_worker_ws import _FakeTgManager

    logs: list[str] = []
    ctx = _make_ctx(tmp_path, logs)

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": {
                    "after": None,
                    "children": [
                        {
                            "data": {
                                "name": "t3_fail1",
                                "id": "fail1",
                                "score": 50,
                                "author": "Alice",
                                "subreddit": "photography",
                                "url_overridden_by_dest": "https://i.redd.it/fail1photo.jpg",
                            }
                        }
                    ],
                }
            },
        )

    async def _fake_direct(*, urls, dest_dir, **_kw):
        (dest_dir / "001_fail1photo.jpg").write_bytes(b"img-data")
        return 1

    provider = RedditProvider(
        http_client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(_handler), **kw),
        sleep_fn=lambda _s: __import__("asyncio").sleep(0),
        direct_downloader=_fake_direct,
    )
    bundles = await provider.run_job(
        ctx,
        {"targets": "u/Alice", "sort": "new", "request_delay_sec": 0},
        creds=None,
    )
    assert bundles[0].archived_external_ids == ["fail1"]

    async def _boom_upload(**_kwargs):
        raise RuntimeError("Simulated Telegram upload failure")

    monkeypatch.setattr("app.archiver_core.upload_volume_with_watchdog", _boom_upload)

    async def _noop_log(_m: str) -> None:
        pass

    with pytest.raises(RuntimeError, match="Simulated Telegram upload failure"):
        await pack_upload_and_record(
            settings=ctx.settings,
            db=ctx.db,
            tg_manager=_FakeTgManager(ctx.settings.staging_dir),
            staging_dir=ctx.staging_dir,
            archive_dir=ctx.archive_dir,
            bundles=bundles,
            log_cb=_noop_log,
        )

    # Failed upload MUST NOT record post ID in archived_reddit_posts
    assert "fail1" not in ctx.db.get_archived_reddit_ids()


@pytest.mark.asyncio
async def test_reddit_zero_new_posts_completes_cleanly_without_empty_bundle(tmp_path: Path) -> None:
    logs: list[str] = []
    ctx = _make_ctx(tmp_path, logs)
    ctx.db.record_reddit_archived(["only1", "only2"], target_key="reddit:alice:seed")

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": {
                    "after": None,
                    "children": [
                        {"data": {"name": "t3_only1", "id": "only1", "score": 50, "url_overridden_by_dest": "https://i.redd.it/only1.jpg"}},
                        {"data": {"name": "t3_only2", "id": "only2", "score": 50, "url_overridden_by_dest": "https://i.redd.it/only2.jpg"}},
                    ],
                }
            },
        )

    dl_called = False

    async def _fake_direct(**_kw):
        nonlocal dl_called
        dl_called = True
        return 0

    provider = RedditProvider(
        http_client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(_handler), **kw),
        sleep_fn=lambda _s: __import__("asyncio").sleep(0),
        direct_downloader=_fake_direct,
    )
    bundles = await provider.run_job(
        ctx,
        {"targets": "u/Alice", "sort": "new", "request_delay_sec": 0},
        creds=None,
    )
    assert bundles == []
    assert dl_called is False
    assert "Skipped 2 already-archived post(s); downloading 0 new post(s)..." in "\n".join(logs)


@pytest.mark.asyncio
async def test_reddit_deep_history_arctic_shift_past_1000_boundary_ties_and_dedup(tmp_path: Path) -> None:
    logs: list[str] = []
    ctx = _make_ctx(tmp_path, logs)

    # Seed 15 consecutive already-archived posts inside Phase 1 + 1 older post inside Arctic Shift
    ctx.db.record_reddit_archived(
        [f"live{i:04d}" for i in range(1, 16)] + ["asarch1"],
        target_key="reddit:deepuser:seed",
    )

    as_queries: list[dict[str, str]] = []
    info_queries: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        path = request.url.path
        params = dict(request.url.params)

        if host == "arctic-shift.photon-reddit.com":
            as_queries.append(params)
            before = params.get("before", "")
            if before == "5001":
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            # Boundary duplicate from Phase 1 (must dedup!)
                            {"id": "live1000", "name": "t3_live1000", "created_utc": 5000, "score": 10, "url_overridden_by_dest": "https://i.redd.it/live1000.jpg"},
                            # Already-archived in DB (must skip!)
                            {"id": "asarch1", "name": "t3_asarch1", "created_utc": 4500, "score": 10, "url_overridden_by_dest": "https://i.redd.it/asarch1.jpg"},
                            # New post #1 at timestamp 4000
                            {"id": "asnew1", "name": "t3_asnew1", "created_utc": 4000, "score": 10, "url_overridden_by_dest": "https://i.redd.it/asnew1.jpg"},
                            # Gallery missing gallery_data/media_metadata -> must hydrate via /api/info.json!
                            {"id": "asgal1", "name": "t3_asgal1", "created_utc": 4000, "score": 10, "is_gallery": True, "url": "https://www.reddit.com/gallery/asgal1"},
                        ]
                    },
                )
            if before == "4001":
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            # Same boundary second 4000 as page 1 (must NOT be dropped!)
                            {"id": "asnew1", "name": "t3_asnew1", "created_utc": 4000, "score": 10, "url_overridden_by_dest": "https://i.redd.it/asnew1.jpg"},
                            {"id": "asnewtie", "name": "t3_asnewtie", "created_utc": 4000, "score": 10, "url_overridden_by_dest": "https://i.redd.it/asnewtie.jpg"},
                            {"id": "asold3", "name": "t3_asold3", "created_utc": 3000, "score": 10, "url_overridden_by_dest": "https://i.redd.it/asold3.jpg"},
                        ]
                    },
                )
            return httpx.Response(200, json={"data": []})

        if path == "/api/info.json":
            info_queries.append(params.get("id", ""))
            return httpx.Response(
                200,
                json={
                    "data": {
                        "children": [
                            {
                                "data": {
                                    "id": "asgal1",
                                    "name": "t3_asgal1",
                                    "score": 10,
                                    "is_gallery": True,
                                    "gallery_data": {"items": [{"media_id": "m1"}]},
                                    "media_metadata": {
                                        "m1": {"status": "valid", "s": {"u": "https://i.redd.it/hydrated_gal1.png"}}
                                    },
                                }
                            }
                        ]
                    }
                },
            )

        # Live Reddit Phase 1: 10 pages x 100 posts = 1,000 posts (returning after cursor on page 10)
        after = params.get("after", "")
        page_idx = 1 if not after else int(after.split("_p")[1])
        start_num = (page_idx - 1) * 100 + 1
        children = [
            {
                "data": {
                    "name": f"t3_live{n:04d}",
                    "id": f"live{n:04d}",
                    "created_utc": 6000 - n,
                    "score": 20,
                    "url_overridden_by_dest": f"https://i.redd.it/live{n:04d}.jpg",
                }
            }
            for n in range(start_num, start_num + 100)
        ]
        next_after = f"t3_p{page_idx + 1}"
        return httpx.Response(200, json={"data": {"after": next_after, "children": children}})

    got_direct: list[str] = []

    async def _fake_direct(*, urls, dest_dir, **_kw):
        got_direct.extend(urls)
        for i, _u in enumerate(urls, start=1):
            (dest_dir / f"{i:04d}.jpg").write_bytes(b"img")
        return len(urls)

    provider = RedditProvider(
        http_client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(_handler), **kw),
        sleep_fn=lambda _s: __import__("asyncio").sleep(0),
        direct_downloader=_fake_direct,
        rate_backoff_base_sec=0.0,
    )
    bundles = await provider.run_job(
        ctx,
        {"targets": "u/DeepUser", "sort": "new", "deep_history": True, "request_delay_sec": 0},
        creds=None,
    )

    assert len(bundles) == 1
    assert as_queries[0]["author"] == "DeepUser"
    assert as_queries[0]["before"] == "5001"
    assert as_queries[1]["before"] == "4001"
    assert info_queries == ["t3_asgal1"]
    # 985 new live posts + 4 new Arctic Shift posts (asnew1, hydrated_gal1, asnewtie, asold3)
    assert "https://i.redd.it/live0999.jpg" in got_direct
    assert "https://i.redd.it/live1000.jpg" in got_direct
    assert got_direct.count("https://i.redd.it/live1000.jpg") == 1
    assert "https://i.redd.it/asnew1.jpg" in got_direct
    assert got_direct.count("https://i.redd.it/asnew1.jpg") == 1
    assert "https://i.redd.it/asnewtie.jpg" in got_direct
    assert "https://i.redd.it/asold3.jpg" in got_direct
    assert "https://i.redd.it/hydrated_gal1.png" in got_direct
    assert "https://i.redd.it/asarch1.jpg" not in got_direct
    assert "asnewtie" in bundles[0].archived_external_ids
    assert "asgal1" in bundles[0].archived_external_ids
    assert "asarch1" not in bundles[0].archived_external_ids
    assert "[Reddit][ArcticShift]" in "\n".join(logs)


@pytest.mark.asyncio
async def test_reddit_arctic_shift_422_timeout_fallback_to_top_sweep(tmp_path: Path) -> None:
    logs: list[str] = []
    ctx = _make_ctx(tmp_path, logs)
    as_attempts = [0]

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "arctic-shift.photon-reddit.com":
            as_attempts[0] += 1
            if as_attempts[0] <= 2:
                return httpx.Response(422, json={"error": "unprocessable"})
            raise httpx.ReadTimeout("Simulated Arctic Shift timeout")

        params = dict(request.url.params)
        sort_q = params.get("sort", "new")
        if sort_q == "top":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "after": None,
                        "children": [
                            {"data": {"name": "t3_topold1", "id": "topold1", "score": 500, "url_overridden_by_dest": "https://i.redd.it/topold1.jpg"}},
                            {"data": {"name": "t3_live0001", "id": "live0001", "score": 400, "url_overridden_by_dest": "https://i.redd.it/live0001.jpg"}},
                        ],
                    }
                },
            )
        if sort_q == "controversial":
            return httpx.Response(200, json={"data": {"after": None, "children": []}})

        after = params.get("after", "")
        page_idx = 1 if not after else int(after.split("_p")[1])
        start_num = (page_idx - 1) * 100 + 1
        children = [
            {
                "data": {
                    "name": f"t3_live{n:04d}",
                    "id": f"live{n:04d}",
                    "created_utc": 9000 - n,
                    "score": 10,
                    "url_overridden_by_dest": f"https://i.redd.it/live{n:04d}.jpg",
                }
            }
            for n in range(start_num, start_num + 100)
        ]
        return httpx.Response(200, json={"data": {"after": f"t3_p{page_idx + 1}", "children": children}})

    got_direct: list[str] = []

    async def _fake_direct(*, urls, dest_dir, **_kw):
        got_direct.extend(urls)
        (dest_dir / "001.jpg").write_bytes(b"img")
        return len(urls)

    provider = RedditProvider(
        http_client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(_handler), **kw),
        sleep_fn=lambda _s: __import__("asyncio").sleep(0),
        direct_downloader=_fake_direct,
        rate_backoff_base_sec=0.0,
    )
    bundles = await provider.run_job(
        ctx,
        {"targets": "u/FallbackUser", "sort": "new", "deep_history": True, "request_delay_sec": 0},
        creds=None,
    )

    assert len(bundles) == 1
    assert as_attempts[0] == 4  # 1 initial + 3 retries (422, 422, timeout, timeout)
    assert "https://i.redd.it/topold1.jpg" in got_direct
    assert got_direct.count("https://i.redd.it/live0001.jpg") == 1
    assert "topold1" in bundles[0].archived_external_ids
    joined = "\n".join(logs)
    assert "HTTP 422" in joined
    assert "sweeping live multi-sort (top, controversial)" in joined


@pytest.mark.asyncio
async def test_reddit_download_emits_live_progress_and_transfer_bytes(tmp_path: Path) -> None:
    from http.server import BaseHTTPRequestHandler, HTTPServer

    payload_bytes = b"\x89PNG\r\n\x1a\n" + (b"x" * 70_000)

    class _ImgHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "image/png")
            self.end_headers()
            self.wfile.write(payload_bytes)

        def log_message(self, format, *args):
            pass

    srv = HTTPServer(("127.0.0.1", 0), _ImgHandler)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        logs: list[str] = []
        progress_events: list[dict[str, Any]] = []
        transfer_events: list[dict[str, Any]] = []

        ctx = _make_ctx(tmp_path, logs)

        async def _emit(p: dict[str, Any]) -> None:
            progress_events.append(dict(p))

        def _report(**kw: Any) -> None:
            transfer_events.append(dict(kw))

        ctx.emit_progress = _emit
        ctx.report_transfer = _report

        def _handler(_request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "data": {
                        "after": None,
                        "children": [
                            {"data": {"name": "t3_dl1", "id": "dl1", "score": 10, "url_overridden_by_dest": f"http://127.0.0.1:{port}/one.png"}},
                            {"data": {"name": "t3_dl2", "id": "dl2", "score": 10, "url_overridden_by_dest": f"http://127.0.0.1:{port}/two.png"}},
                        ],
                    }
                },
            )

        provider = RedditProvider(
            http_client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(_handler), **kw),
            sleep_fn=lambda _s: __import__("asyncio").sleep(0),
        )
        bundles = await provider.run_job(
            ctx,
            {"targets": "u/ProgUser", "sort": "new", "request_delay_sec": 0},
            creds=None,
        )
        assert len(bundles) == 1
        assert bundles[0].file_count == 2

        stages = [e.get("stage") for e in progress_events]
        assert "scanning" in stages
        assert "downloading" in stages
        dl_events = [e for e in progress_events if e.get("stage") == "downloading"]
        assert any((e.get("bytes_done") or 0) >= len(payload_bytes) * 2 for e in dl_events)
        assert any(e.get("files_done") == 2 for e in dl_events)

        dl_transfers = [e for e in transfer_events if e.get("phase") == "downloading" and (e.get("delta_bytes") or 0) > 0]
        assert sum(int(e["delta_bytes"]) for e in dl_transfers) == len(payload_bytes) * 2
    finally:
        srv.shutdown()


def test_rewrite_preview_to_ireddit_and_legacy_dedup_match() -> None:
    # Signed preview gallery URL with mime fallback
    p1, f1 = rewrite_preview_to_ireddit(
        "https://preview.redd.it/abc123def456?width=1080&amp;auto=webp&amp;s=deadbeef",
        media_id="abc123def456",
        mime_type="image/png",
    )
    assert p1 == "https://i.redd.it/abc123def456.png"
    assert f1 == "https://preview.redd.it/abc123def456?width=1080&auto=webp&s=deadbeef"

    # Direct preview URL without media_id
    p2, f2 = rewrite_preview_to_ireddit(
        "https://preview.redd.it/xyz987654321.jpeg?width=640&s=123",
    )
    assert p2 == "https://i.redd.it/xyz987654321.jpeg"
    assert f2 == "https://preview.redd.it/xyz987654321.jpeg?width=640&s=123"

    # Nested non-media path untouched
    nested = "https://preview.redd.it/award_images/t5_abc/icon.png"
    assert rewrite_preview_to_ireddit(nested) == (nested, "")

    # Existing i.redd.it untouched
    direct = "https://i.redd.it/keepme123456.jpg"
    assert rewrite_preview_to_ireddit(direct) == (direct, "")

    # Gallery using media_id + mime_type matches legacy i.redd.it archived_media_keys
    from app.providers.reddit import _post_matches_legacy_reddit_media

    gal_post = {
        "id": "g99",
        "is_gallery": True,
        "gallery_data": {"items": [{"media_id": "samplepic0001"}]},
        "media_metadata": {
            "samplepic0001": {
                "status": "valid",
                "m": "image/jpeg",
                "s": {"u": "https://preview.redd.it/samplepic0001.jpeg?width=1000&s=old"},
            }
        },
    }
    ext = extract_reddit_post_media(gal_post)
    assert ext["direct_media"] == ["https://i.redd.it/samplepic0001.jpeg"]
    assert _post_matches_legacy_reddit_media(ext, {"samplepic0001.jpeg"}) is True


@pytest.mark.asyncio
async def test_download_direct_urls_fallback_on_404_and_all_404_summary(tmp_path: Path) -> None:
    from app.providers.cli_runner import download_direct_urls

    img_bytes = b"\x89PNG\r\n\x1a\n" + b"a" * 128
    requested: list[str] = []

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        if request.url.host == "i.redd.it":
            return httpx.Response(404)
        if request.url.host == "preview.redd.it" and "live" in str(request.url):
            return httpx.Response(200, headers={"Content-Type": "image/png"}, content=img_bytes)
        return httpx.Response(404)

    real_async_client = httpx.AsyncClient

    def _patched_client(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(_mock_handler)
        return real_async_client(*args, **kwargs)

    # 1. Verify i.redd.it 404 falls back to preview.redd.it and all-404 URLs skip cleanly
    logs: list[str] = []

    async def _log(m: str) -> None:
        logs.append(m)

    import app.providers.cli_runner as cli_runner_mod

    orig_cls = cli_runner_mod.httpx.AsyncClient
    cli_runner_mod.httpx.AsyncClient = _patched_client  # type: ignore[assignment]
    try:
        stats: dict[str, int] = {}
        saved = await download_direct_urls(
            urls=[
                "https://i.redd.it/fbitem00001.png",
                "https://i.redd.it/deleted0002.png",
            ],
            dest_dir=tmp_path / "dl",
            headers={},
            cookies={},
            delay_sec=0,
            log_cb=_log,
            fallback_urls={
                "https://i.redd.it/fbitem00001.png": "https://preview.redd.it/live_fbitem.png?s=ok",
                "https://i.redd.it/deleted0002.png": "https://preview.redd.it/dead_item.png?s=old",
            },
            stats=stats,
        )
        assert saved == 1
        assert stats["fallback_used"] == 1
        assert stats["skipped_404"] == 1
        assert "retrying fallback https://preview.redd.it/live_fbitem.png?s=ok" in "\n".join(logs)

        # 2. All-404 post inside RedditProvider.run_job does not crash and logs deleted/404 summary
        r_logs: list[str] = []
        ctx = _make_ctx(tmp_path / "all404", r_logs)

        def _reddit_handler(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "data": {
                        "after": None,
                        "children": [
                            {
                                "data": {
                                    "name": "t3_deadgal",
                                    "id": "deadgal",
                                    "score": 10,
                                    "is_gallery": True,
                                    "gallery_data": {"items": [{"media_id": "dead1"}, {"media_id": "dead2"}]},
                                    "media_metadata": {
                                        "dead1": {"status": "valid", "m": "image/jpeg", "s": {"u": "https://preview.redd.it/dead1.jpg?s=bad"}},
                                        "dead2": {"status": "valid", "m": "image/jpeg", "s": {"u": "https://preview.redd.it/dead2.jpg?s=bad"}},
                                    },
                                }
                            }
                        ],
                    }
                },
            )

        provider = RedditProvider(
            http_client_factory=lambda **kw: real_async_client(transport=httpx.MockTransport(_reddit_handler), **kw),
            sleep_fn=lambda _s: __import__("asyncio").sleep(0),
        )
        bundles = await provider.run_job(
            ctx,
            {"targets": "u/DeadGalleryUser", "sort": "new", "request_delay_sec": 0},
            creds=None,
        )
        assert bundles == []
        joined = "\n".join(r_logs)
        assert "skipped_404=2" in joined
        assert "Downloaded 0 file(s); skipped 2 deleted/404 URL(s)." in joined
    finally:
        cli_runner_mod.httpx.AsyncClient = orig_cls
