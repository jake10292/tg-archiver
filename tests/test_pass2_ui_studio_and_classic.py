"""Headless Chromium UI & Visual Geometry audit tests for Pass 2 (Studio + Classic layouts, mobile, lightbox, curation)."""

from __future__ import annotations

import dataclasses
import socket
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import uvicorn

from app.config import Settings, load_settings
from app.crypto import CryptoManager
from app.db import Database, tokenize_for_fts
from app.server import create_app


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    kw: dict[str, Any] = {
        "base_dir": tmp_path,
        "db_path": tmp_path / "archiver.db",
        "session_path": tmp_path / "archiver_session",
        "staging_dir": tmp_path / "temp_staging",
        "archive_dir": tmp_path / "temp_archives",
        "thumbnails_dir": tmp_path / "thumbnails",
        "hosted_media_dir": tmp_path / "temp_hosted_media",
        "index_csv_path": tmp_path / "master_index.csv",
        "progress_json_path": tmp_path / "progress.json",
        "parent_cache_json_path": tmp_path / "parent_cache.json",
        "api_id": 12345,
        "api_hash": "0123456789abcdef",
        "backup_channel": -1001000000007,
        "zip_password": "UiTestZipPassword!",
        "app_encryption_key": "test-master-secret",
        "disk_guard_min_free_gb": 0.01,
        "dashboard_user": "",
        "dashboard_password_hash": "",
        "session_secret": "",
    }
    kw.update(overrides)
    return dataclasses.replace(load_settings(tmp_path / "nonexistent.env"), **kw)


class _DummyTgManager:
    @asynccontextmanager
    async def acquire(self, **_kw: Any):
        yield SimpleNamespace()

    async def close(self) -> None:
        return None


def _write_solid_webp(path: Path, width: int, height: int, rgb: tuple[int, int, int]) -> int:
    from PIL import Image

    path.parent.mkdir(parents=True, exist_ok=True)
    im = Image.new("RGB", (width, height), rgb)
    im.save(path, format="WEBP", quality=75)
    return int(path.stat().st_size)


def _seed_ui_fixture_db(db: Database, settings: Settings) -> dict[str, Any]:
    """Populate realistic multi-batch, portrait+landscape thumbs, failed+running jobs, and orphan temp dir."""
    db.init_schema()
    settings.thumbnails_dir.mkdir(parents=True, exist_ok=True)

    # Set 1: Large portrait photography set with 6 batches + 320 slides (tests batch collapse + windowed filmstrip!)
    long_caption = (
        "Complete studio photography showcase with high-resolution vertical portraits and behind-the-scenes clips. "
        "Includes outdoor night shoot, studio rim lighting variations, bonus raw gallery folders, and full archive splits."
    )
    multi_set_id = 0
    with db.connect() as conn:
        for idx, bnum in enumerate([10, 11, 12, 13, 14, 15], start=1):
            b_id = db.get_or_create_batch(
                conn,
                bnum,
                f"backup_{bnum:04d}",
                source_site="mega",
                destination="telegram",
                created_at=f"2026-12-1{idx}T10:00:00+00:00",
            )
            vol_name = f"backup_{bnum:04d}.7z.001"
            conn.execute(
                """
                INSERT INTO archive_volumes(
                    batch_id, volume_name, volume_index, size_bytes,
                    backup_channel_id, telegram_msg_id, web_link, tg_link, uploaded_at
                ) VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?)
                """,
                (
                    b_id,
                    vol_name,
                    500_000_000,
                    settings.backup_channel,
                    2000 + bnum,
                    f"https://t.me/c/1000000007/{2000 + bnum}",
                    f"tg://privatepost?channel=1000000007&post={2000 + bnum}",
                    f"2026-12-1{idx}T10:00:00+00:00",
                ),
            )
            tokens = tokenize_for_fts("#River", "#River #photography #portrait", f"part_{idx}", long_caption, "", "", "mega")
            cur = conn.execute(
                """
                INSERT INTO archive_sets(
                    batch_id, source_site, source_channel_id, source_url, post_date,
                    first_msg_id, last_msg_id, file_count, folder_name,
                    caption, creator_name, all_tags, set_group_key,
                    search_tokens, created_at
                ) VALUES (?, 'mega', 0, 'https://mega.nz/s/VOk123', ?, ?, ?, 60, ?, ?, '#River', '#River #photography #portrait', 'mega:VOk123', ?, ?)
                """,
                (
                    b_id,
                    f"2026-12-1{idx} 10:00:00",
                    idx,
                    idx,
                    f"2026-12-1{idx}_River_Part{idx}",
                    long_caption,
                    tokens,
                    f"2026-12-1{idx}T10:00:00+00:00",
                ),
            )
            if multi_set_id == 0:
                multi_set_id = int(cur.lastrowid)

    # Generate 2 distinct WebP files and register 320 slide rows pointing cleanly to them (fast!)
    portrait_rel = f"set_{multi_set_id}/0001.webp"
    land_rel = f"set_{multi_set_id}/0002.webp"
    p_sz = _write_solid_webp(settings.thumbnails_dir / portrait_rel, 180, 320, (70, 120, 210))
    l_sz = _write_solid_webp(settings.thumbnails_dir / land_rel, 320, 180, (190, 90, 130))
    with db.connect() as conn:
        for s_idx in range(1, 321):
            use_port = s_idx % 2 == 1
            conn.execute(
                """
                INSERT INTO archive_set_thumbs(
                    set_id, seq_index, relpath, media_type, filename, size_bytes, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, '2026-12-16T10:00:00Z')
                """,
                (
                    multi_set_id,
                    s_idx,
                    portrait_rel if use_port else land_rel,
                    "video" if s_idx == 2 else "image",
                    f"slide_{s_idx:03d}.{'mp4' if s_idx == 2 else 'jpg'}",
                    p_sz if use_port else l_sz,
                ),
            )

    # Set 2: Telegram Video Set
    db.upsert_telegram_channel(channel_id=-1001000000005, title="Main Photography Feed")
    with db.connect() as conn:
        b2 = db.get_or_create_batch(
            conn, 16, "backup_0016", source_site="telegram", source_channel_id=-1001000000005, created_at="2026-12-17T12:00:00Z"
        )
        conn.execute(
            """
            INSERT INTO archive_volumes(
                batch_id, volume_name, volume_index, size_bytes,
                backup_channel_id, telegram_msg_id, web_link, tg_link, uploaded_at
            ) VALUES (?, 'backup_0016.7z.001', 1, 250000000, ?, 2050, 'https://t.me/c/1000000007/2050', 'tg://privatepost?channel=1000000007&post=2050', '2026-12-17T12:00:00Z')
            """,
            (b2, settings.backup_channel),
        )
        t2 = tokenize_for_fts("#Mountain", "#Mountain #video #dance", "Mountain_Video_Set", "Short 60fps clip", "", "", "telegram")
        cur2 = conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, post_date,
                first_msg_id, last_msg_id, file_count, folder_name,
                caption, creator_name, all_tags, set_group_key,
                search_tokens, created_at
            ) VALUES (?, 'telegram', -1001000000005, '2026-12-17 12:00:00', 501, 505, 8, 'Mountain_Video_Set', 'Short 60fps clip', '#Mountain', '#Mountain #video #dance', 'tg:-1001000000005:501', ?, '2026-12-17T12:00:00Z')
            """,
            (b2, t2),
        )
        tg_set_id = int(cur2.lastrowid)

    vid_rel = f"set_{tg_set_id}/0001.webp"
    v_sz = _write_solid_webp(settings.thumbnails_dir / vid_rel, 320, 180, (50, 175, 140))
    db.add_set_thumb(
        set_id=tg_set_id,
        seq_index=1,
        relpath=vid_rel,
        media_type="video",
        filename="mountain_clip.mp4",
        size_bytes=v_sz,
    )

    # Set 3: Text-only / no-thumb legacy set to verify aligned empty stage & neighbor uniformity
    with db.connect() as conn:
        b3 = db.get_or_create_batch(conn, 17, "backup_0017", source_site="mega", created_at="2026-12-18T01:00:00Z")
        conn.execute(
            """
            INSERT INTO archive_volumes(
                batch_id, volume_name, volume_index, size_bytes,
                backup_channel_id, telegram_msg_id, web_link, tg_link, uploaded_at
            ) VALUES (?, 'backup_0017.7z.001', 1, 90000000, ?, 2060, 'https://t.me/c/1000000007/2060', 'tg://privatepost?channel=1000000007&post=2060', '2026-12-18T01:00:00Z')
            """,
            (b3, settings.backup_channel),
        )
        t3 = tokenize_for_fts("", "#mega", "Uncat_Set", "No preview thumbnail legacy pack", "", "", "mega")
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, source_url, post_date,
                first_msg_id, last_msg_id, file_count, folder_name,
                caption, creator_name, all_tags, set_group_key,
                search_tokens, created_at
            ) VALUES (?, 'mega', 0, 'https://mega.nz/file/abc#xyz', '2026-12-18 01:00:00', 1, 1, 4, 'Uncat_Set', 'No preview thumbnail legacy pack', '', '#mega', 'mega:abc', ?, '2026-12-18T01:00:00Z')
            """,
            (b3, t3),
        )

    # Jobs: 1 paused (live progress w/ speed & ETA) + 1 failed (for Retry button test) + 1 orphan temp dir
    j_paused = db.create_job(site_key="mega", params={"urls": "https://mega.nz/s/VOk123", "set_title": "River Wave"})
    db.update_job(
        j_paused["id"],
        status="paused",
        progress={"stage": "downloading", "percent": 48.5, "mb_per_sec": 12.4, "eta_seconds": 135, "wave": 2, "waves_total": 5},
    )
    j_failed = db.create_job(site_key="mediafire", params={"urls": "https://www.mediafire.com/file/xyz123/set.rar/file"})
    db.update_job_checkpoint(j_failed["id"], {"completed_units": ["u1"]})
    db.update_job(j_failed["id"], status="failed", error_text="Simulated transient error", finished_at="2026-12-18T00:00:00Z")

    orphan = settings.staging_dir / f"job_{j_failed['id']}"
    orphan.mkdir(parents=True, exist_ok=True)
    (orphan / "stale.part").write_bytes(b"Z" * 4096)

    return {"failed_job_id": j_failed["id"], "paused_job_id": j_paused["id"]}


@contextmanager
def _run_test_server(tmp_path: Path):
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    meta = _seed_ui_fixture_db(db, settings)
    app = create_app(settings=settings, db=db, tg_manager=_DummyTgManager(), start_worker=False)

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
        yield f"http://127.0.0.1:{port}", settings, db, meta
    finally:
        server.should_exit = True
        th.join(timeout=4.0)


def test_pass2_studio_and_classic_modes_desktop(tmp_path: Path) -> None:
    """Verify Studio (default) & Classic switcher, curation, lightbox (320 slides + zoom + video pause), directory, retry & storage health."""
    from playwright.sync_api import sync_playwright

    with _run_test_server(tmp_path) as (base_url, cfg, db, meta):
        with sync_playwright() as pw:
            browser = pw.chromium.launch(
                headless=True,
                executable_path=cfg.playwright_chromium_path or None,
                args=["--no-sandbox", "--disable-dev-shm-usage"],
            )
            try:
                context = browser.new_context(viewport={"width": 1440, "height": 900})
                page = context.new_page()
                console_errors: list[str] = []
                page_errors: list[str] = []
                page.on("console", lambda msg: console_errors.append(msg.text) if msg.type == "error" else None)
                page.on("pageerror", lambda err: page_errors.append(str(err)))

                page.goto(base_url, wait_until="networkidle")
                page.wait_for_selector(".set-card")

                # 1. Default Studio layout + sidebar + single-row topbar + zero horizontal overflow
                assert page.evaluate("() => document.body.dataset.uiLayout") == "studio"
                assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")
                topbar_box = page.locator("#appTopbar .topbar-inner").bounding_box()
                assert topbar_box is not None and topbar_box["height"] <= 72

                # 2. Default ungrouped view splits 6 Mega waves into 6 cards; enable Group Parts for grouped-card assertions
                assert page.locator('.set-card[data-group-key="mega:VOk123"]').count() == 6
                with page.expect_response(lambda r: "/api/sets?" in r.url and "grouped=true" in r.url, timeout=5000):
                    page.click("#groupedToggleBtn")
                page.wait_for_function(
                    """() => document.querySelectorAll('.set-card[data-group-key="mega:VOk123"]').length === 1"""
                )
                first_card = page.locator('.set-card[data-group-key="mega:VOk123"]')
                stage_box = first_card.locator(".card-thumb-stage").bounding_box()
                hdr_box = first_card.locator(".card-header").bounding_box()
                assert stage_box is not None and hdr_box is not None
                assert stage_box["y"] < hdr_box["y"]

                # Second card landscape stage height matches first card portrait stage height cleanly (no jagged grid)
                second_card = page.locator('.set-card[data-group-key="tg:-1001000000005:501"]')
                stage_box_2 = second_card.locator(".card-thumb-stage").bounding_box()
                assert stage_box_2 is not None and abs(stage_box["height"] - stage_box_2["height"]) <= 2.0

                # 3. Batch badge collapse (>3 batches) & caption more/less
                collapse_btn = first_card.locator(".batch-collapse-btn")
                assert "Batch #0010–#0015 (6)" in collapse_btn.inner_text()
                collapse_btn.click()
                assert first_card.locator(".batch-extra-wrap").is_visible()
                more_btn = first_card.locator(".caption-more-btn")
                assert more_btn.inner_text().strip() == "more"
                more_btn.click()
                assert more_btn.inner_text().strip() == "less"

                # 4. Collapsible Archive Volumes stays collapsed until toggled & bulk buttons outside
                assert first_card.locator(".volumes-drawer").is_hidden()
                assert first_card.get_by_role("button", name="📋 Copy All Links (6)").is_visible()

                # 5. Favorite toggle + Inline Edit Modal + Reload URL Persistence
                first_card.locator(".stage-fav-btn").click()
                page.wait_for_function(
                    """() => document.querySelector('.set-card[data-group-key="mega:VOk123"] .stage-fav-btn').classList.contains('is-fav')"""
                )

                # Inline edit Uncat set
                uncat_card = page.locator('.set-card[data-group-key="mega:abc"]')
                uncat_card.locator(".card-edit-btn").click()
                assert page.locator("#editSetModal").is_visible()
                page.fill("#editSetCreator", "LakeVista")
                page.fill("#editSetTags", "#mega #eva")
                page.click("#saveEditSetBtn")
                page.wait_for_selector("#editSetModal", state="hidden")
                assert "#LakeVista" in uncat_card.locator(".creator-badge").inner_text()

                # 6. Bulk Select Mode & Floating Bar
                page.click("#bulkSelectToggleBtn")
                assert page.locator("#cardsContainer").evaluate("el => el.classList.contains('is-selecting')")
                second_card.locator(".card-select-chk").click()
                uncat_card.locator(".card-select-chk").click()
                assert page.locator("#bulkActionBar").is_visible()
                assert "2 selected" in page.locator("#bulkSelectedCount").inner_text()
                page.click("#bulkDoneBtn")
                assert page.locator("#bulkActionBar").is_hidden()

                # 7. Sort, Random/Shuffle, Density, Directory & URL State Sync
                page.select_option("#archiveSortSelect", "random")
                page.wait_for_timeout(200)
                assert page.locator("#reshuffleBtn").is_visible()
                assert "sort=random" in page.url and "seed=" in page.url

                page.click('#gridDensitySeg button[data-density="compact"]')
                assert page.locator("#cardsContainer").get_attribute("data-density") == "compact"

                page.click("#tagsDirectoryBtn")
                assert page.locator("#directoryModal").is_visible()
                page.click('#directoryKindSeg button[data-kind="tags"]')
                page.fill("#directorySearchInput", "video")
                page.locator("#directoryListContainer .directory-item").first.click()
                assert page.locator("#directoryModal").is_hidden()
                assert "tag=%23video" in page.url

                # Keyboard "/" focuses search when not typing
                page.keyboard.press("/")
                assert page.evaluate("() => document.activeElement.id") == "searchInput"

                # Collapse sidebar + reload -> verify both layout, density, collapsed sidebar, and URL filters persist!
                page.click("#sidebarCollapseBtn")
                assert page.evaluate("() => document.body.classList.contains('sidebar-collapsed')")
                page.reload(wait_until="networkidle")
                page.wait_for_selector(".set-card")
                assert page.evaluate("() => document.body.dataset.uiLayout") == "studio"
                assert page.evaluate("() => document.body.classList.contains('sidebar-collapsed')")
                assert page.locator("#cardsContainer").get_attribute("data-density") == "compact"
                assert "tag=%23video" in page.url

                # Clear filters for Lightbox check on 320-slide River card (re-enable Group Parts after Reset All)
                page.click("#resetFiltersBtn")
                page.wait_for_function(
                    """() => document.querySelectorAll('.set-card[data-group-key="mega:VOk123"]').length === 6"""
                )
                with page.expect_response(lambda r: "/api/sets?" in r.url and "grouped=true" in r.url, timeout=5000):
                    page.click("#groupedToggleBtn")
                page.wait_for_function(
                    """() => document.querySelectorAll('.set-card[data-group-key="mega:VOk123"]').length === 1"""
                )

                import os
                sdir = os.environ.get("PASS2_AUDIT_SCREENSHOTS", "")
                if sdir:
                    Path(sdir).mkdir(parents=True, exist_ok=True)
                    page.screenshot(path=str(Path(sdir) / "studio_desktop_1440.png"))

                # 8. Video Pause Hygiene + Lightbox Zoom/Keyboard/Windowed Filmstrip (320 slides)
                page.evaluate(
                    """() => {
                        const v = document.createElement('video');
                        v.id = 'dummyBgVideo';
                        v.muted = true;
                        Object.defineProperty(v, 'paused', { value: false, configurable: true, writable: true });
                        v.pause = function() { window._bgVideoPausedByLightbox = true; };
                        document.body.appendChild(v);
                    }"""
                )
                first_card.locator(".stage-lightbox-btn").click()
                assert page.locator("#thumbLightboxModal").is_visible()
                assert page.evaluate("() => Boolean(window._bgVideoPausedByLightbox)")
                assert page.locator("#lightboxFilmstrip .filmstrip-tile").count() <= 25
                assert "1 / 320" in page.locator("#lightboxCounter").inner_text()

                page.click("#lightboxZoomInBtn")
                assert page.locator("#lightboxZoomResetBtn").inner_text().strip() == "150%"
                if sdir:
                    page.screenshot(path=str(Path(sdir) / "studio_lightbox_1440.png"))
                page.keyboard.press("ArrowRight")
                assert "2 / 320" in page.locator("#lightboxCounter").inner_text()
                assert page.locator("#lightboxZoomResetBtn").inner_text().strip() == "100%"
                page.keyboard.press("Escape")
                assert page.locator("#thumbLightboxModal").is_hidden()

                # 9. Workspace Tabs, Queue ETA + Retry, Custom Site, Storage Health
                page.click('#navTabsBar button[data-tab-id="jobs"]')
                page.wait_for_selector(".job-card")
                jobs_text = page.locator("#jobsListContainer").inner_text()
                assert "12.4 MB/s" in jobs_text and "ETA 2m 15s" in jobs_text

                failed_card = page.locator(f'.job-card[data-job-id="{meta["failed_job_id"]}"]')
                failed_card.get_by_role("button", name="↻ Retry").click()
                page.wait_for_function(
                    f"""() => document.querySelector('.job-card[data-job-id="{meta["failed_job_id"]}"]').dataset.jobStatus === 'queued'"""
                )

                # Maintenance: Storage & Health + Clean Orphaned Temp Dirs
                page.click("#maintenanceMenuBtn")
                page.click("#storageHealthBtn")
                assert page.locator("#storageHealthModal").is_visible()
                page.wait_for_function("() => document.getElementById('storageHealthBody').innerText.includes('orphan')")
                page.click("#cleanupOrphansBtn")
                page.wait_for_selector(".toast.success")
                page.click("#cancelStorageHealthBtn")

                # Add Custom Site -> appears in BOTH Studio & Classic
                page.click(".nav-tab-add")
                page.fill("#csDisplayName", "GalleryCustom")
                page.click('#customSiteForm button[type="submit"]')
                page.wait_for_selector('#navTabsBar button[data-tab-id^="provider:"]', timeout=5000)

                # 10. Live Switch to Classic without losing page state + Reload Persistence
                page.evaluate("() => { window._sameDocumentAlive = true; }")
                page.click('#layoutModeSeg button[data-layout="classic"]')
                assert page.evaluate("() => window._sameDocumentAlive === true")
                assert page.evaluate("() => document.body.dataset.uiLayout === 'classic'")
                assert "GalleryCustom" in page.locator("#navTabsBar").inner_text()
                if sdir:
                    page.click('#navTabsBar button[data-tab-id="archive"]')
                    page.wait_for_selector(".set-card")
                    page.screenshot(path=str(Path(sdir) / "classic_desktop_1440.png"))

                page.reload(wait_until="networkidle")
                assert page.evaluate("() => document.body.dataset.uiLayout === 'classic'")
                page.click('#navTabsBar button[data-tab-id="archive"]')
                page.wait_for_selector(".set-card")

                # Switch back cleanly to Studio default
                page.click('#layoutModeSeg button[data-layout="studio"]')
                assert page.evaluate("() => document.body.dataset.uiLayout === 'studio'")

                assert console_errors == []
                assert page_errors == []
            finally:
                browser.close()


def test_pass2_mobile_and_tablet_responsive_layout(tmp_path: Path) -> None:
    """Verify tablet (900x800) drawer + phone (390x844) 1-col layout, single-row header, touch swipe & zoomed swipe lock."""
    from playwright.sync_api import sync_playwright

    with _run_test_server(tmp_path) as (base_url, cfg, _db, _meta):
        with sync_playwright() as pw:
            browser = pw.chromium.launch(
                headless=True,
                executable_path=cfg.playwright_chromium_path or None,
                args=["--no-sandbox", "--disable-dev-shm-usage"],
            )
            try:
                # Tablet 900x800 drawer test
                ctx_tab = browser.new_context(viewport={"width": 900, "height": 800})
                p_tab = ctx_tab.new_page()
                p_tab_errs: list[str] = []
                p_tab.on("pageerror", lambda e: p_tab_errs.append(str(e)))
                p_tab.goto(base_url, wait_until="networkidle")
                p_tab.wait_for_selector(".set-card")
                assert p_tab.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")
                p_tab.click("#mobileSidebarBtn")
                assert p_tab.evaluate("() => document.body.classList.contains('sidebar-mobile-open')")
                p_tab.wait_for_function("() => document.getElementById('appSidebar').getBoundingClientRect().x >= -2")
                sb_box = p_tab.locator("#appSidebar").bounding_box()
                assert sb_box is not None and sb_box["x"] >= -2
                p_tab.click('#navTabsBar button[data-tab-id="jobs"]')
                assert not p_tab.evaluate("() => document.body.classList.contains('sidebar-mobile-open')")
                assert p_tab_errs == []
                ctx_tab.close()

                # Phone 390x844 touch + overflow + header + lightbox swipe lock test
                ctx_mob = browser.new_context(viewport={"width": 390, "height": 844}, has_touch=True)
                p_mob = ctx_mob.new_page()
                mob_errs: list[str] = []
                mob_cons_errs: list[str] = []
                p_mob.on("pageerror", lambda e: mob_errs.append(str(e)))
                p_mob.on("console", lambda m: mob_cons_errs.append(m.text) if m.type == "error" else None)

                p_mob.goto(base_url, wait_until="networkidle")
                p_mob.wait_for_selector(".set-card")

                # Single-row mobile header + zero horizontal overflow
                import os
                sdir = os.environ.get("PASS2_AUDIT_SCREENSHOTS", "")
                if sdir:
                    Path(sdir).mkdir(parents=True, exist_ok=True)
                    p_mob.screenshot(path=str(Path(sdir) / "studio_mobile_390.png"))
                assert p_mob.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")
                top_row = p_mob.locator("#appTopbar .topbar-inner").bounding_box()
                assert top_row is not None and top_row["height"] <= 62
                title_box = p_mob.locator("#activeViewTitle").bounding_box()
                assert title_box is not None and title_box["width"] >= 40
                more_btn_box = p_mob.locator("#mobileHeaderMoreBtn").bounding_box()
                assert more_btn_box is not None and (more_btn_box["x"] + more_btn_box["width"]) <= 390

                # Gallery stacks to 1 column cleanly on 390px phone
                card1 = p_mob.locator(".set-card").nth(0).bounding_box()
                card2 = p_mob.locator(".set-card").nth(1).bounding_box()
                assert card1 is not None and card2 is not None
                assert card1["width"] >= 330 and card2["y"] > card1["y"] + 50

                # Touch Lightbox: swipe left advances slide when unzoomed, and does NOT advance when zoomed!
                p_mob.locator('.set-card[data-group-key="mega:VOk123"] .stage-lightbox-btn').click()
                assert p_mob.locator("#thumbLightboxModal").is_visible()
                assert "1 / 320" in p_mob.locator("#lightboxCounter").inner_text()

                # Dispatch touch swipe left at 100% zoom -> slide moves to 2 / 320
                p_mob.evaluate(
                    """() => {
                        const st = document.getElementById('lightboxStage');
                        const mkTouch = (x, y) => new Touch({ identifier: 1, target: st, clientX: x, clientY: y });
                        st.dispatchEvent(new TouchEvent('touchstart', { touches: [mkTouch(300, 400)], bubbles: true }));
                        st.dispatchEvent(new TouchEvent('touchmove', { touches: [mkTouch(120, 405)], bubbles: true }));
                        st.dispatchEvent(new TouchEvent('touchend', { touches: [], bubbles: true }));
                    }"""
                )
                assert "2 / 320" in p_mob.locator("#lightboxCounter").inner_text()

                # Zoom in to 150%, then swipe left -> MUST remain on slide 2 (pans instead of switching slides!)
                p_mob.click("#lightboxZoomInBtn")
                assert p_mob.locator("#lightboxZoomResetBtn").inner_text().strip() == "150%"
                p_mob.evaluate(
                    """() => {
                        const st = document.getElementById('lightboxStage');
                        const mkTouch = (x, y) => new Touch({ identifier: 2, target: st, clientX: x, clientY: y });
                        st.dispatchEvent(new TouchEvent('touchstart', { touches: [mkTouch(300, 400)], bubbles: true }));
                        st.dispatchEvent(new TouchEvent('touchmove', { touches: [mkTouch(120, 405)], bubbles: true }));
                        st.dispatchEvent(new TouchEvent('touchend', { touches: [], bubbles: true }));
                    }"""
                )
                assert "2 / 320" in p_mob.locator("#lightboxCounter").inner_text()

                p_mob.click("#closeLightboxBtn")
                assert mob_errs == []
                assert mob_cons_errs == []
                ctx_mob.close()
            finally:
                browser.close()
