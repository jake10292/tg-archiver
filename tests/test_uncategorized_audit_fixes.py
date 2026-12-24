"""Tests for Uncategorized auto-tagging audit fixes, deterministic/AI fallback, caption inheritance, and filter UI."""

from __future__ import annotations

import asyncio
import socket
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import uvicorn
from fastapi.testclient import TestClient

from app.ai_organizer import analyze_uncategorized_batch
from app.crypto import CryptoManager
from app.db import Database, extract_tags_from_caption
from app.providers.telegram import should_merge_telegram_bundle
from app.server import create_app
from app.telegram_smart import (
    classify_telegram_message,
    cleanup_existing_creator_tags,
    extract_smart_creator_metadata,
    is_promo_post,
    normalize_creators_with_ai_batch,
)
from tests.test_db_migration import _make_settings

SAMPLE_CAPTION = (
    "🔖#samplelake\n"
    "🏷️#DawnStudio #nature #art\n"
    "Photo by DawnStudio-gallery | Subscribe for updates\n"
    "📷→Join our newsletter📷"
)

CH_GALLERY_PROFILE = {
    "channel_pattern": "direct_media",
    "generic_tags": ["art", "nature", "lighting", "food", "street", "sky", "travel", "sports"],
    "promo_keywords": ["Search our directory", "Browse partner offers", "Subscribe for updates", "Join our newsletter"],
}


class _DummyTgManager:
    async def close(self) -> None:
        return None


def test_sample_caption_and_creator_patterns_deterministic_extraction() -> None:
    # Sample caption (with and without channel promo_keywords profile)
    creator_tag, tags = extract_tags_from_caption(SAMPLE_CAPTION)
    assert creator_tag == "#samplelake"
    assert "#samplelake" in tags and "#DawnStudio" in tags and "#nature" in tags and "#art" in tags

    parsed = extract_smart_creator_metadata(SAMPLE_CAPTION, profile=CH_GALLERY_PROFILE)
    assert parsed["creator_name"] == "#samplelake"
    assert parsed["is_promo"] is False
    assert "Join our newsletter" not in parsed["cleaned_caption"]
    assert "Subscribe for updates" not in parsed["cleaned_caption"]

    # AI footer promo_keywords must NOT cause real posts to be dropped as promo_ad
    assert is_promo_post(SAMPLE_CAPTION, profile=CH_GALLERY_PROFILE) is False
    assert (
        classify_telegram_message(
            SimpleNamespace(id=678, raw_text=SAMPLE_CAPTION, photo=None, document=None),
            is_comment=False,
            profile=CH_GALLERY_PROFILE,
            skip_promo_chatter=True,
        )[0]
        == "keep"
    )
    # Pure promo / search bot ads MUST still be skipped
    assert is_promo_post("Search our directory Browse partner offers", profile=CH_GALLERY_PROFILE) is True
    assert is_promo_post("#crosspromo Follow our sponsors", profile=CH_GALLERY_PROFILE) is True
    assert (
        is_promo_post("Paid promotion for a directory t.me/examplebot?start=a_1")
        is True
    )

    # Inline photography creator patterns, @-labels, and title-dash forms
    assert extract_tags_from_caption("Photo by DawnStudio-gallery | Subscribe for updates")[0] == "#DawnStudio"
    assert extract_tags_from_caption("Shot by BrookStudio-collection")[0] == "#BrookStudio"
    assert extract_tags_from_caption("Author@TrailWorks - Outdoor collection (704 files)")[0] == "#TrailWorks"
    assert extract_tags_from_caption("#art #sky | Created by PeakStudio")[0] == "#PeakStudio"
    assert extract_tags_from_caption("CaféTrail - Photographer | Winter walk (126 files)")[0] == "#CaféTrail"
    # Bookmark tag priority even after generic tags
    assert extract_tags_from_caption("#art #nature\n🔖#samplelake")[0] == "#samplelake"
    # Names beginning with "Art" are not truncated
    assert extract_tags_from_caption("Author@ArtMia Nature gallery")[0] == "#ArtMia"
    # Generic descriptive/format tags never become creator_name
    assert extract_tags_from_caption("#art #nature #flowers #night #winter #preview #sky #art")[0] == ""


def test_text_only_header_merges_with_captionless_media_when_caption_at_end() -> None:
    t0 = datetime(2026, 4, 7, 9, 4, 58, tzinfo=timezone.utc)
    header_msg = SimpleNamespace(id=678, date=t0, raw_text=SAMPLE_CAPTION, photo=None, document=None, grouped_id=None, reply_to=None)
    media_msg = SimpleNamespace(id=679, date=t0 + timedelta(seconds=1), raw_text="", photo=None, document=SimpleNamespace(size=5_000_000), grouped_id=None, reply_to=None)
    next_header = SimpleNamespace(id=680, date=t0 + timedelta(seconds=2), raw_text="🔖#skyline\n🏷️#nature", photo=None, document=None, grouped_id=None, reply_to=None)

    assert (
        should_merge_telegram_bundle(
            [header_msg],
            media_msg,
            max_bundle_mb=11000,
            max_bundle_msgs=100,
            bundle_window_sec=180,
            caption_at_end=True,
        )
        is True
    )
    assert (
        should_merge_telegram_bundle(
            [header_msg, media_msg],
            next_header,
            max_bundle_mb=11000,
            max_bundle_msgs=100,
            bundle_window_sec=180,
            caption_at_end=True,
        )
        is False
    )


def test_smart_ai_failure_refusal_and_empty_fall_back_to_deterministic(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    ch_id = -1001000000003
    db.upsert_telegram_channel(channel_id=ch_id, title="Sky Gallery", role="source", username="exampleGallery")
    db.save_telegram_channel_profile(ch_id, CH_GALLERY_PROFILE, title="Sky Gallery")
    db.save_telegram_channel_rule_profile(
        ch_id,
        {
            "enabled": True,
            "creator_regexes": [r"Guest label:\s*([^\s|]+)"],
            "character_regexes": [],
            "hashtag_strategy": "first_non_generic",
            "line_position_hint": "any",
            "generic_tags": [],
            "promo_skip_keywords": [],
            "promo_skip_regexes": [],
            "caption_strip_regexes": [],
            "reply_thread_behavior": "default",
            "source": "manual",
        },
    )

    class _RefusingAI:
        async def complete_json(self, **_kw: Any) -> dict[str, Any]:
            raise ValueError("Safety blocked: prohibited content")

    class _EmptyAI:
        async def complete_json(self, **_kw: Any) -> dict[str, Any]:
            return {"items": [{"index": 0, "creator_name": "Uncategorized", "extra_tags": []}]}

        async def complete_json_with_meta(self, **_kw: Any) -> dict[str, Any]:
            return {
                "data": {"items": [{"index": 0, "creator": "Uncategorized", "tags": []}]},
                "usage": {"input_tokens": 10, "output_tokens": 5, "thinking_tokens": 0, "total_tokens": 15},
                "provider": "gemini",
                "model": "gemini-3.5-flash-lite",
            }

    class _SafetyOrganizerAI:
        async def complete_json_with_meta(self, **_kw: Any) -> dict[str, Any]:
            raise ValueError("Safety blocked by filter")

    # 1) normalize_creators_with_ai_batch falls back on AI error AND on "Uncategorized"
    res_err = asyncio.run(
        normalize_creators_with_ai_batch(
            [{"key": "1", "caption": SAMPLE_CAPTION, "all_tags": ""}],
            settings=cfg,
            db=db,
            profile=CH_GALLERY_PROFILE,
            ai_client=_RefusingAI(),  # type: ignore[arg-type]
        )
    )
    assert res_err["1"]["creator_name"] == "#samplelake"
    assert res_err["1"]["is_promo"] is False

    res_empty = asyncio.run(
        normalize_creators_with_ai_batch(
            [{"key": "2", "caption": "Guest label: PineStudio #nature", "all_tags": ""}],
            settings=cfg,
            db=db,
            profile=CH_GALLERY_PROFILE,
            rule_profile=db.get_telegram_channel(ch_id)["rule_profile"],
            ai_client=_EmptyAI(),  # type: ignore[arg-type]
        )
    )
    assert res_empty["2"]["creator_name"] == "#PineStudio"

    # 2) analyze_uncategorized_batch falls back on both "Uncategorized" and safety-block error
    groups = [
        {"set_group_key": "tg:1", "source_channel_id": ch_id, "folder_name": "f1", "caption": SAMPLE_CAPTION, "all_tags": ""},
        {"set_group_key": "tg:2", "source_channel_id": ch_id, "folder_name": "f2", "caption": "Guest label: PineStudio #nature", "all_tags": ""},
    ]
    out_empty = asyncio.run(
        analyze_uncategorized_batch(groups, settings=cfg, db=db, ai_client=_EmptyAI())
    )
    assert out_empty["suggestions"][0]["creator"] == "#samplelake"
    assert "Deterministic fallback" in out_empty["suggestions"][0]["reason"]
    assert out_empty["suggestions"][1]["creator"] == "#PineStudio"

    out_blk = asyncio.run(
        analyze_uncategorized_batch(groups, settings=cfg, db=db, ai_client=_SafetyOrganizerAI())
    )
    assert [s["creator"] for s in out_blk["suggestions"]] == ["#samplelake", "#PineStudio"]

    # 3) cleanup_existing_creator_tags re-tags using upgraded extractor + channel rule_profile
    with db.connect() as conn:
        b_id = db.get_or_create_batch(conn, 599, "backup_0599", source_site="telegram", source_channel_id=ch_id)
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id,
                file_count, folder_name, caption, creator_name, all_tags, set_group_key, created_at
            ) VALUES (?, 'telegram', ?, '2026-04-07 09:04:59', 678, 679, 2, 'test_599', ?, '', '', ?, '2026-04-07T09:04:59Z')
            """,
            (b_id, ch_id, SAMPLE_CAPTION, f"tg:{ch_id}:678"),
        )
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id,
                file_count, folder_name, caption, creator_name, all_tags, set_group_key, created_at
            ) VALUES (?, 'telegram', ?, '2026-04-07 09:10:00', 680, 680, 1, 'test_rule', 'Guest label: PineStudio #nature', '', '', ?, '2026-04-07T09:10:00Z')
            """,
            (b_id, ch_id, f"tg:{ch_id}:680"),
        )
    clean_res = asyncio.run(
        cleanup_existing_creator_tags(cfg, db, channel_id=ch_id, dry_run=False, use_ai=False)
    )
    assert clean_res["updated"] == 2
    by_gk = {it["set_group_key"]: it["creator_name"] for it in db.search_sets(limit=10)["items"]}
    assert by_gk[f"tg:{ch_id}:678"] == "#samplelake"
    assert by_gk[f"tg:{ch_id}:680"] == "#PineStudio"


def _seed_uncategorized_filter_db(db: Database) -> None:
    ch1 = -1001000000003
    ch2 = -1001000000008
    db.upsert_telegram_channel(channel_id=ch1, title="Sky Gallery", role="source")
    db.upsert_telegram_channel(channel_id=ch2, title="Outdoor Photography Club", role="source")
    rows_ch1 = [
        ("2026-04-07 09:04:59", 1, "empty_set", "alpha clip", "", "", "g_empty"),
        ("2026-04-07 09:05:00", 2, "ws_set", "beta clip", "   ", "", "g_ws"),
        ("2026-04-07 09:06:00", 3, "literal_uncat", "gamma clip", "Uncategorized", "", "g_lit"),
        ("2026-04-07 09:07:00", 4, "tagged_samplelake", "🔖#samplelake", "#samplelake", "#samplelake", "g_tagged"),
        # Mixed group (part 1 empty, part 2 categorized) must NOT show as uncategorized!
        ("2026-04-07 09:08:00", 5, "mixed_p1", "", "", "", "g_mixed"),
        ("2026-04-07 09:08:01", 6, "mixed_p2", "🔖#SkyStudio", "#SkyStudio", "#SkyStudio", "g_mixed"),
    ]
    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 101, "backup_0101", source_site="telegram", source_channel_id=ch1)
        b2 = db.get_or_create_batch(conn, 102, "backup_0102", source_site="telegram", source_channel_id=ch2)
        for pdate, mid, fname, cap, creator_tag, tags, gk in rows_ch1:
            conn.execute(
                """
                INSERT INTO archive_sets(
                    batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id,
                    file_count, folder_name, caption, creator_name, all_tags, set_group_key, created_at
                ) VALUES (?, 'telegram', ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?)
                """,
                (b1, ch1, pdate, mid, mid, fname, cap, creator_tag, tags, gk, pdate.replace(" ", "T") + "Z"),
            )
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id,
                file_count, folder_name, caption, creator_name, all_tags, set_group_key, created_at
            ) VALUES (?, 'telegram', ?, '2026-04-08 09:00:00', 10, 10, 1, 'ch2_hash_uncat', 'delta clip', '#uncategorized', '', 'g_null', '2026-04-08T09:00:00Z')
            """,
            (b2, ch2),
        )


def test_uncategorized_only_api_and_db_filtering(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    _seed_uncategorized_filter_db(db)

    app = create_app(settings=cfg, db=db, tg_manager=_DummyTgManager(), start_worker=False)
    with TestClient(app) as client:
        facets = client.get("/api/facets").json()
        assert facets["uncategorized_count"] == 4

        all_res = client.get("/api/sets?limit=20").json()
        assert all_res["total"] == 6

        uncat_res = client.get("/api/sets?uncategorized_only=true&limit=20").json()
        assert uncat_res["total"] == 4
        keys = {it["set_group_key"] for it in uncat_res["items"]}
        assert keys == {"g_empty", "g_ws", "g_lit", "g_null"}

        # Compose with channel filter
        ch_res = client.get("/api/sets?uncategorized_only=true&source_channel_id=-1001000000003").json()
        assert ch_res["total"] == 3
        assert {it["set_group_key"] for it in ch_res["items"]} == {"g_empty", "g_ws", "g_lit"}

        # Compose with search query
        q_res = client.get("/api/sets?uncategorized_only=true&q=delta").json()
        assert q_res["total"] == 1
        assert q_res["items"][0]["set_group_key"] == "g_null"

        # Compose with pagination
        p_res = client.get("/api/sets?uncategorized_only=true&sort=batch_desc&limit=2&offset=0").json()
        assert p_res["total"] == 4
        assert len(p_res["items"]) == 2


def test_uncategorized_filter_ui_studio_and_classic_playwright(tmp_path: Path) -> None:
    from playwright.sync_api import sync_playwright

    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    _seed_uncategorized_filter_db(db)
    app = create_app(settings=cfg, db=db, tg_manager=_DummyTgManager(), start_worker=False)

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    th = threading.Thread(target=server.run, daemon=True)
    th.start()
    try:
        deadline = time.monotonic() + 8.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.05)
        assert server.started
        base_url = f"http://127.0.0.1:{port}"

        with sync_playwright() as pw:
            browser = pw.chromium.launch(
                headless=True,
                executable_path=cfg.playwright_chromium_path or None,
                args=["--no-sandbox", "--disable-dev-shm-usage"],
            )
            try:
                ctx = browser.new_context(viewport={"width": 1440, "height": 900})
                page = ctx.new_page()
                console_errors: list[str] = []
                page_errors: list[str] = []
                page.on("console", lambda m: console_errors.append(m.text) if m.type == "error" else None)
                page.on("pageerror", lambda err: page_errors.append(str(err)))

                page.goto(base_url, wait_until="networkidle")
                page.wait_for_selector("#uncategorizedOnlyBtn")

                for layout, vp in (
                    ("studio", {"width": 1440, "height": 900}),
                    ("classic", {"width": 1440, "height": 900}),
                    ("studio", {"width": 390, "height": 844}),
                    ("classic", {"width": 390, "height": 844}),
                ):
                    page.set_viewport_size(vp)
                    page.click(f'#layoutModeSeg button[data-layout="{layout}"]')
                    btn = page.locator("#uncategorizedOnlyBtn")
                    assert btn.is_visible()
                    box = btn.bounding_box()
                    assert box is not None and box["x"] >= 0 and (box["x"] + box["width"]) <= vp["width"]
                    # Default UI is ungrouped: 7 rows total, 5 uncategorized rows (includes mixed_p1)
                    assert page.locator("#groupedToggleBtn").get_attribute("aria-pressed") == "false"
                    assert page.locator("#uncategorizedFilterCountBadge").inner_text().strip() == "5"
                    assert "batches" in page.locator("#resultsSummary").inner_text()
                    assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")

                    # Toggle Uncategorized ON in ungrouped mode -> 5 cards
                    with page.expect_response(
                        lambda r: "/api/sets?" in r.url and "uncategorized_only=true" in r.url and "grouped=false" in r.url,
                        timeout=5000,
                    ) as resp_info:
                        btn.click()
                    assert resp_info.value.status == 200
                    assert btn.get_attribute("aria-pressed") == "true"
                    page.wait_for_selector(".active-filter-chip")
                    assert "Uncategorized Only" in page.locator("#activeFiltersPills").inner_text()
                    page.wait_for_function("() => document.querySelectorAll('#cardsContainer .set-card').length === 5")
                    assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")

                    # Toggle Group Parts ON -> 4 uncategorized grouped sets (excludes g_mixed)
                    with page.expect_response(
                        lambda r: "/api/sets?" in r.url and "uncategorized_only=true" in r.url and "grouped=true" in r.url,
                        timeout=5000,
                    ) as grp_resp:
                        page.click("#groupedToggleBtn")
                    assert grp_resp.value.status == 200
                    assert page.locator("#uncategorizedFilterCountBadge").inner_text().strip() == "4"
                    assert "grouped sets" in page.locator("#resultsSummary").inner_text()
                    page.wait_for_function("() => document.querySelectorAll('#cardsContainer .set-card').length === 4")

                    # Reset clears both toggles & restores all 7 ungrouped batch cards
                    with page.expect_response(
                        lambda r: "/api/sets?" in r.url and "uncategorized_only=true" not in r.url and "grouped=false" in r.url,
                        timeout=5000,
                    ):
                        page.click("#resetFiltersBtn")
                    assert btn.get_attribute("aria-pressed") == "false"
                    assert page.locator("#groupedToggleBtn").get_attribute("aria-pressed") == "false"
                    page.wait_for_function("() => document.querySelectorAll('#cardsContainer .set-card').length === 7")

                assert console_errors == [], f"Console errors: {console_errors}"
                assert page_errors == [], f"Page errors: {page_errors}"
                ctx.close()
            finally:
                browser.close()
    finally:
        server.should_exit = True
        th.join(timeout=4.0)
