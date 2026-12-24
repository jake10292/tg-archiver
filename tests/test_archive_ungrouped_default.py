"""Tests for per-batch ungrouped Archive Browser default, Group Parts toggle, and thumbnail batch labels."""

from __future__ import annotations

import socket
import threading
import time
from pathlib import Path

from PIL import Image
import uvicorn
from fastapi.testclient import TestClient

from app.crypto import CryptoManager
from app.db import Database
from app.server import create_app
from tests.test_db_migration import _make_settings


class _DummyTgManager:
    async def close(self) -> None:
        return None


def _seed_21_wave_mega(db: Database, *, thumbs_dir: Path | None = None, count: int = 21) -> None:
    gk = "mega:SAMPLEFOLDER"
    with db.connect() as conn:
        for i in range(count):
            bnum = 548 + i
            bid = db.get_or_create_batch(conn, bnum, f"backup_{bnum:04d}", source_site="mega", source_channel_id=0)
            vol_name = f"backup_{bnum:04d}.7z.001"
            conn.execute(
                """
                INSERT INTO archive_volumes(
                    batch_id, volume_index, volume_name, size_bytes, telegram_msg_id,
                    backup_channel_id, web_link, tg_link
                ) VALUES (?, 1, ?, ?, ?, -1001000000007, ?, ?)
                """,
                (bid, vol_name, (i + 1) * 100 * 1024 * 1024, 9000 + i, f"https://t.me/c/1/{9000+i}", f"tg://privatepost?channel=1&post={9000+i}"),
            )
            cur = conn.execute(
                """
                INSERT INTO archive_sets(
                    batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id,
                    file_count, folder_name, caption, creator_name, all_tags, set_group_key, created_at
                ) VALUES (?, 'mega', 0, ?, 0, 0, ?, ?, ?, '', '#mega', ?, ?)
                """,
                (
                    bid,
                    f"2026-12-18 10:{i:02d}:00",
                    10 + i,
                    f"wave_{i + 1:02d}",
                    f"Wave {i + 1}/{count}",
                    gk,
                    f"2026-12-18T10:{i:02d}:00Z",
                ),
            )
            sid = int(cur.lastrowid)
            if thumbs_dir is not None:
                tp = thumbs_dir / f"set_{sid}" / "0001.webp"
                tp.parent.mkdir(parents=True, exist_ok=True)
                Image.new("RGB", (16, 16), (40 + i * 10, 90, 180)).save(tp, format="WEBP")
            conn.execute(
                """
                INSERT INTO archive_set_thumbs(set_id, seq_index, relpath, media_type, source_msg_id, filename, size_bytes, created_at)
                VALUES (?, 1, ?, 'video', NULL, ?, 12345, '2026-12-18T10:00:00Z')
                """,
                (sid, f"set_{sid}/0001.webp", f"{i + 1} (1).mp4"),
            )


def test_ungrouped_21_wave_mega_api_and_grouped_batch_labels(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    _seed_21_wave_mega(db, count=21)

    app = create_app(settings=cfg, db=db, tg_manager=_DummyTgManager(), start_worker=False)
    with TestClient(app) as client:
        # Ungrouped: 21 separate cards, each with only its own thumbnail and volume
        u_res = client.get("/api/sets?grouped=false&sort=batch_desc&limit=50").json()
        assert u_res["grouped"] is False
        assert u_res["total"] == 21
        assert len(u_res["items"]) == 21
        card_keys = {it["card_key"] for it in u_res["items"]}
        assert len(card_keys) == 21
        for it in u_res["items"]:
            assert len(it["batch_nums"]) == 1
            bnum = it["batch_nums"][0]
            assert len(it["thumbs"]) == 1
            assert it["thumbs"][0]["batch_num"] == bnum
            assert it["thumbs"][0]["batch_label"] == f"Batch #{bnum:04d}"
            assert it["thumbs"][0]["batch_id"] is not None
            assert len(it["volumes"]) == 1
            assert it["volumes"][0]["volume_name"] == f"backup_{bnum:04d}.7z.001"
            assert it["total_files"] == 10 + (bnum - 548)

        # Random sort & largest_size sort work cleanly when ungrouped
        sz_res = client.get("/api/sets?grouped=false&sort=largest_size&limit=5").json()
        assert sz_res["items"][0]["batch_nums"] == [568]
        r1 = client.get("/api/sets?grouped=false&sort=random&seed=abc123&limit=5").json()
        r2 = client.get("/api/sets?grouped=false&sort=random&seed=abc123&limit=5").json()
        assert [it["card_key"] for it in r1["items"]] == [it["card_key"] for it in r2["items"]]

        # Grouped: 1 combined card with 21 thumbnails, each carrying batch_id/batch_num/batch_label
        g_res = client.get("/api/sets?grouped=true&limit=50").json()
        assert g_res["grouped"] is True
        assert g_res["total"] == 1
        card = g_res["items"][0]
        assert len(card["thumbs"]) == 21
        assert card["thumbs"][0]["batch_label"] == "Batch #0548"
        assert card["thumbs"][0]["label"] == "1 (1).mp4"
        assert card["thumbs"][-1]["batch_label"] == "Batch #0568"
        assert len(card["volumes"]) == 21


def _check_search_response_order(page) -> None:
    # Deliberately ignore AbortSignal at transport level. This also exercises a
    # response whose body is still being parsed when the next search starts.
    result = page.evaluate("""async () => {
        const original = window.fetch;
        const pending = [];
        window.fetch = (url, options) => {
            if (!url.startsWith("/api/sets?")) return original(url, options);
            return new Promise((resolve, reject) => {
                pending.push({resolve, reject, signal: options.signal});
            });
        };
        const reply = seed => ({ok: true, json: async () => ({
            items: [], total: 0, limit: 24, offset: 0, grouped: false, seed
        })});
        try {
            const old = loadSets();
            const failed = loadSets();
            const latest = loadSets();
            pending[2].resolve(reply("current"));
            await latest;
            pending[0].resolve(reply("stale"));
            pending[1].reject(new Error("stale failure"));
            await Promise.all([old, failed]);
            const before = els.resultsSummary.textContent;
            const typing = loadSets();
            els.searchInput.value = "typing";
            els.searchInput.dispatchEvent(new Event("input"));
            pending[3].resolve(reply("during debounce"));
            await typing;
            return [state.seed, before, pending.map(p => p.signal.aborted)];
        } finally {
            window.fetch = original;
            state.seed = "";
            state.q = "";
            els.searchInput.value = "";
            await loadSets();
        }
    }""")
    assert result == ["current", "Showing 0–0 of 0 batches", [True, True, False, True]]


def test_archive_browser_ungrouped_default_group_parts_and_uncat_playwright(tmp_path: Path) -> None:
    from playwright.sync_api import sync_playwright

    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    # 3-wave Mega share: 2 uncategorized + 1 categorized (#samplelake), plus 1 categorized TG post
    _seed_21_wave_mega(db, thumbs_dir=cfg.thumbnails_dir, count=3)
    with db.connect() as conn:
        conn.execute("UPDATE archive_sets SET creator_name = '#samplelake' WHERE folder_name = 'wave_03'")
        b_tg = db.get_or_create_batch(conn, 551, "backup_0551", source_site="telegram", source_channel_id=-1001000000003)
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id,
                file_count, folder_name, caption, creator_name, all_tags, set_group_key, created_at
            ) VALUES (?, 'telegram', -1001000000003, '2026-12-18 11:00:00', 100, 100, 2, 'tg_set', '🔖#SkyStudio', '#SkyStudio', '#SkyStudio', 'tg:1:100', '2026-12-18T11:00:00Z')
            """,
            (b_tg,),
        )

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
                page.wait_for_selector("#groupedToggleBtn")

                for layout, vp in (
                    ("studio", {"width": 1440, "height": 900}),
                    ("classic", {"width": 1440, "height": 900}),
                    ("studio", {"width": 390, "height": 844}),
                    ("classic", {"width": 390, "height": 844}),
                ):
                    page.set_viewport_size(vp)
                    page.click(f'#layoutModeSeg button[data-layout="{layout}"]')
                    grp_btn = page.locator("#groupedToggleBtn")
                    uncat_btn = page.locator("#uncategorizedOnlyBtn")

                    # Default ungrouped view: 4 cards, 2 uncategorized
                    assert grp_btn.is_visible()
                    assert grp_btn.get_attribute("aria-pressed") == "false"
                    assert "Showing 1–4 of 4 batches" in page.locator("#resultsSummary").inner_text()
                    assert page.locator("#uncategorizedFilterCountBadge").inner_text().strip() == "2"
                    page.wait_for_function("() => document.querySelectorAll('#cardsContainer .set-card').length === 4")
                    assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")

                    # Toggle Uncategorized ON in ungrouped mode -> 2 cards
                    with page.expect_response(
                        lambda r: "/api/sets?" in r.url and "grouped=false" in r.url and "uncategorized_only=true" in r.url,
                        timeout=5000,
                    ):
                        uncat_btn.click()
                    page.wait_for_function("() => document.querySelectorAll('#cardsContainer .set-card').length === 2")
                    assert "Showing 1–2 of 2 batches" in page.locator("#resultsSummary").inner_text()

                    # Toggle Group Parts ON while Uncategorized active -> 0 grouped uncategorized sets
                    with page.expect_response(
                        lambda r: "/api/sets?" in r.url and "grouped=true" in r.url and "uncategorized_only=true" in r.url,
                        timeout=5000,
                    ):
                        grp_btn.click()
                    assert "grouped=1" in page.url
                    assert page.locator("#uncategorizedFilterCountBadge").inner_text().strip() == "0"
                    assert "Showing 0–0 of 0 grouped sets" in page.locator("#resultsSummary").inner_text()
                    page.wait_for_function("() => document.querySelectorAll('#cardsContainer .set-card').length === 0")

                    # Turn Uncategorized OFF while grouped -> 2 grouped cards + carousel shows Batch #0548 label
                    with page.expect_response(
                        lambda r: "/api/sets?" in r.url and "grouped=true" in r.url and "uncategorized_only=true" not in r.url,
                        timeout=5000,
                    ):
                        uncat_btn.click()
                    page.wait_for_function("() => document.querySelectorAll('#cardsContainer .set-card').length === 2")
                    assert "Showing 1–2 of 2 grouped sets" in page.locator("#resultsSummary").inner_text()
                    assert "Batch #0548 · 1 (1).mp4" in page.locator(".carousel-slide-label").first.inner_text()
                    assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")

                    # Reset All returns to ungrouped default (4 batches)
                    with page.expect_response(
                        lambda r: "/api/sets?" in r.url and "grouped=false" in r.url and "uncategorized_only=true" not in r.url,
                        timeout=5000,
                    ):
                        page.click("#resetFiltersBtn")
                    assert grp_btn.get_attribute("aria-pressed") == "false"
                    page.wait_for_function("() => document.querySelectorAll('#cardsContainer .set-card').length === 4")
                    _check_search_response_order(page)

                assert console_errors == [], f"Console errors: {console_errors}"
                assert page_errors == [], f"Page errors: {page_errors}"
                ctx.close()
            finally:
                browser.close()
    finally:
        server.should_exit = True
        th.join(timeout=4.0)
