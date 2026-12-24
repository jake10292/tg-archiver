"""Headless Chromium Playwright UI tests for Pass 3 modals across Studio & Classic (desktop & phone)."""

from __future__ import annotations

import socket
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import uvicorn

from app.crypto import CryptoManager
from app.db import Database, tokenize_for_fts
from app.server import create_app
from tests.test_pass2_ui_studio_and_classic import _DummyTgManager, _make_settings
from tests.test_pass3_sorting_aliases_organizer_rules import _StrictCountingAIClient


@contextmanager
def _run_pass3_ui_server(tmp_path: Path):
    settings = _make_settings(tmp_path, gemini_api_key="test-key")
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    ch_id = -1001000000005
    db.upsert_telegram_channel(channel_id=ch_id, title="Demo Channel", username="test_ch")
    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 1, "backup_0001", source_site="mega")
        b2 = db.get_or_create_batch(conn, 2, "backup_0002", source_site="telegram", source_channel_id=ch_id)
        t1 = tokenize_for_fts("", "#mega", "river_set", "River Studio Alpine Trail Set", "", "", "mega")
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, first_msg_id, last_msg_id,
                file_count, folder_name, caption, creator_name, all_tags, set_group_key,
                search_tokens, created_at
            ) VALUES (?, 'mega', 0, 1, 1, 12, 'river_alpine_trail', 'River Studio Alpine Trail Set', '', '#mega', 'tg:u100', ?, '2026-12-18T02:00:00Z')
            """,
            (b1, t1),
        )
        t2 = tokenize_for_fts("#old_alias", "#old_alias #travel", "alias_set", "Studio Demo", "", "", "telegram")
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, first_msg_id, last_msg_id,
                file_count, folder_name, caption, creator_name, all_tags, set_group_key,
                search_tokens, created_at
            ) VALUES (?, 'telegram', ?, 10, 10, 4, 'tg_10', 'Creator: Robin #gallery\nSpecial offer today', '#old_alias', '#old_alias #travel', 'tg:ch:10', ?, '2026-12-18T01:00:00Z')
            """,
            (b2, ch_id, t2),
        )

    fake_ai = _StrictCountingAIClient(
        responses=[
            # Response 1: AI Organizer preview in Studio
            {
                "items": [
                    {
                        "index": 0,
                        "creator": "#RiverStudio",
                        "character": "Alpine Trail",
                        "tags": ["#photography"],
                        "confidence": "high",
                        "reason": "Folder & caption name river",
                    }
                ]
            },
            # Response 2: AI Channel Rule proposal
            {
                "creator_regexes": [r"Creator:\s*([^\s|]+)"],
                "character_regexes": [],
                "hashtag_strategy": "first_non_generic",
                "line_position_hint": "any",
                "generic_tags": ["gallery"],
                "promo_skip_keywords": ["Sponsored message"],
                "promo_skip_regexes": [],
                "caption_strip_regexes": [r"Special offer.*$"],
                "reply_thread_behavior": "inherit_parent",
                "channel_pattern": "direct_media",
                "summary": "Extract creator after Creator: and strip promo footer.",
            },
        ]
    )

    app = create_app(
        settings=settings,
        db=db,
        tg_manager=_DummyTgManager(),
        ai_client=fake_ai,  # type: ignore[arg-type]
        start_worker=False,
    )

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
        yield f"http://127.0.0.1:{port}", settings, db, ch_id
    finally:
        server.should_exit = True
        th.join(timeout=4.0)


def test_pass3_modals_studio_classic_desktop_and_phone(tmp_path: Path) -> None:
    """Verify Alias Manager, AI Organizer modal (dry-run, apply, undo), & Channel Rule preview modal in Studio & Classic."""
    from playwright.sync_api import sync_playwright

    with _run_pass3_ui_server(tmp_path) as (base_url, cfg, db, ch_id):
        with sync_playwright() as pw:
            browser = pw.chromium.launch(
                headless=True,
                executable_path=cfg.playwright_chromium_path or None,
                args=["--no-sandbox", "--disable-dev-shm-usage"],
            )
            try:
                # --- 1. Studio Desktop (1440x900) ---
                ctx = browser.new_context(viewport={"width": 1440, "height": 900})
                page = ctx.new_page()
                console_errors: list[str] = []
                page_errors: list[str] = []
                page.on("console", lambda m: console_errors.append(m.text) if m.type == "error" else None)
                page.on("pageerror", lambda err: page_errors.append(str(err)))
                page.on("dialog", lambda d: d.accept())

                page.goto(base_url, wait_until="networkidle")
                page.wait_for_selector(".set-card")

                # Alias Manager inside Directory Modal
                page.click("#tagsDirectoryBtn")
                page.wait_for_selector('#directoryKindSeg button[data-kind="aliases"]')
                page.click('#directoryKindSeg button[data-kind="aliases"]')
                page.fill("#aliasInput", "old_alias")
                page.fill("#aliasCanonicalInput", "NewCanon")
                page.click("#addAliasBtn")
                page.wait_for_selector(".alias-row-item")
                assert "#NewCanon" in page.locator(".alias-row-item").first.inner_text()
                page.click("#applyAliasesBtn")
                page.wait_for_timeout(300)
                page.click("#closeDirectoryModalBtn")
                assert "#NewCanon" in page.locator('.set-card[data-group-key="tg:ch:10"] .creator-badge').inner_text()

                # AI Clean Up Uncategorized Organizer: estimate -> dry-run -> apply -> undo
                assert page.locator("#uncategorizedCountBadge").inner_text().strip() == "1"
                page.click("#openAiOrganizerBtn")
                page.wait_for_selector("#aiOrgEstimateBox")
                page.wait_for_timeout(200)
                assert "1 matching set" in page.locator("#aiOrgEstimateBox").inner_text()
                page.click("#aiOrgStartBtn")
                page.wait_for_selector(".org-review-row")
                assert "#RiverStudio" in page.locator(".org-review-edits input").first.input_value()
                page.click("#aiOrgCommitBtn")
                page.wait_for_timeout(350)
                assert "#RiverStudio" in page.locator('.set-card[data-group-key="tg:u100"] .creator-badge').inner_text()

                # Undo last cleanup batch cleanly via modal
                page.click("#openAiOrganizerBtn")
                page.wait_for_selector("#aiOrgUndoLastBtn")
                page.click("#aiOrgUndoLastBtn")
                page.wait_for_timeout(350)
                page.click("#closeAiOrganizerBtn")
                assert db.get_group_summary("tg:u100")["creator_name"] == ""

                # Telegram Channels Tab -> ✨ Analyze Rules -> AI Propose + Live Preview + Save
                page.click('#navTabsBar button[data-tab-id="provider:telegram"]')
                page.wait_for_selector(".channel-picker-card")
                page.locator(".channel-picker-card").first.get_by_role("button", name="✨ Analyze Rules").click()
                page.wait_for_selector("#crAiProposeBtn")
                page.click("#crAiProposeBtn")
                page.wait_for_selector(".cr-preview-row")
                assert "#Robin" in page.locator(".cr-preview-row").first.inner_text()
                page.click("#saveChannelRulesBtn")
                page.wait_for_timeout(350)
                assert "📜 Rules On" in page.locator(".channel-picker-card").first.inner_text()

                # --- 2. Classic Layout Mode (1440x900) ---
                page.click('#layoutModeSeg button[data-layout="classic"]')
                assert page.evaluate("() => document.body.dataset.uiLayout") == "classic"
                page.click('#navTabsBar button[data-tab-id="archive"]')
                page.wait_for_selector("#openAiOrganizerBtn")
                page.click("#openAiOrganizerBtn")
                page.wait_for_selector("#aiOrganizerModal")
                assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")
                page.click("#closeAiOrganizerBtn")

                # --- 3. Phone Viewport (390x844 Studio) ---
                page.set_viewport_size({"width": 390, "height": 844})
                page.click('#layoutModeSeg button[data-layout="studio"]')
                page.click("#openAiOrganizerBtn")
                page.wait_for_selector("#aiOrganizerModal")
                assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")
                page.click("#closeAiOrganizerBtn")

                page.click("#tagsDirectoryBtn")
                page.click('#directoryKindSeg button[data-kind="aliases"]')
                assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")
                page.click("#closeDirectoryModalBtn")

                assert console_errors == [], f"Console errors seen: {console_errors}"
                assert page_errors == [], f"Uncaught page errors seen: {page_errors}"
                ctx.close()
            finally:
                browser.close()
