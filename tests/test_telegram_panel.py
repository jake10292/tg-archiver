from contextlib import asynccontextmanager
from types import SimpleNamespace as NS

import pytest
from fastapi.testclient import TestClient

from app.db import Database
from app.server import create_app
from app.telegram_panel import save_dcs
from tests.test_pass2_ui_studio_and_classic import _make_settings
from tests.test_ui_themes import _browser


class Manager:
    session = NS(dc_id=2)

    @asynccontextmanager
    async def acquire(self):
        yield self

    async def close(self):
        pass

    async def iter_dialogs(self):
        for cid in (-10, -20):
            yield NS(id=cid, entity=NS(title=str(cid), photo=NS(dc_id=5)),
                     is_group=True, message=NS(document=NS(dc_id=4)) if cid == -10 else None)

    async def get_messages(self, cid, limit):
        assert limit == 20
        return [NS(document=NS(dc_id=4)), NS(photo=NS(dc_id=2))] if cid == -10 else []


def test_observed_dcs_and_cached_reads(tmp_path):
    app = create_app(settings=_make_settings(tmp_path), tg_manager=Manager(), start_worker=False)
    with TestClient(app) as client:
        refresh = "/api/telegram/dialogs/refresh"
        dc = client.post(refresh).json()["dc"]
        assert dc["home"] == 2 and dc["channels"]["-10"]["ids"] == [4]
        assert "-20" not in dc["channels"]
        route = "/api/telegram/media-dcs"
        assert client.post(route, json=[-99]).status_code == 400
        result = client.post(route, json=[-10, -20]).json()
        assert result["unavailable"] == 1
        assert result["dc"]["channels"]["-10"]["ids"] == [2, 4]
        client.post(refresh)
        assert client.get("/api/telegram/dialogs").json()["dc"]["channels"] == result["dc"]["channels"]


def cancelled(db, cfg, site="telegram", status="cancelled"):
    jid = db.create_job(site_key=site, params={"channel_id": -10})["id"]
    db.update_job(jid, status=status)
    path = cfg.archive_dir / "pending_uploads" / f"job_{jid}"
    path.mkdir(parents=True)
    (path / "part").write_bytes(b"retry")
    return jid, path


def test_only_idle_cancelled_telegram_cache(tmp_path):
    cfg = _make_settings(tmp_path)
    app = create_app(settings=cfg, tg_manager=Manager(), start_worker=False)
    db = app.state.db
    route = "/api/telegram/cancelled-cache"
    with TestClient(app) as client:
        for site, status in [("upload", "cancelled"), ("telegram", "failed"), ("telegram", "running")]:
            jid, path = cancelled(db, cfg, site, status)
            assert client.delete(f"{route}/{jid}").status_code == 409
            assert path.exists()
        jid, path = cancelled(db, cfg)
        db.update_job_checkpoint(jid, {"cursor": 5})
        target = tmp_path / "protected"
        target.mkdir()
        cfg.staging_dir.mkdir(exist_ok=True)
        (cfg.staging_dir / f"job_{jid}").symlink_to(target)
        assert client.get(route).json()[0]["bytes"] == 5
        app.state.worker._active_tasks[jid] = object()
        try:
            assert client.delete(f"{route}/{jid}").status_code == 409
        finally:
            app.state.worker._active_tasks.pop(jid)
        assert path.exists()
        assert client.delete(f"{route}/{jid}").is_success
        assert not path.exists() and target.exists()
        assert db.get_job_checkpoint(jid) == {"cursor": 5}
        assert db.get_job(jid)["status"] == "cancelled"


@pytest.mark.parametrize("layout", ["studio", "classic"])
def test_channel_dc_and_cancelled_cache_ui(tmp_path, layout, monkeypatch):
    monkeypatch.setattr("tests.test_pass2_ui_studio_and_classic._DummyTgManager", Manager)
    with _browser(tmp_path) as (page, url):
        cfg = _make_settings(tmp_path)
        db = Database(cfg.db_path)
        db.replace_telegram_dialogs([{"channel_id": cid, "title": str(cid), "entity_type": "group"}
                                     for cid in (-10, -20, -30, -40)])
        save_dcs(db, 2, {-10: [2], -20: [4], -30: [2, 4]}, "channel sync")
        jid, path = cancelled(db, cfg)
        page.goto(url, wait_until="networkidle")
        page.click(f'[data-layout="{layout}"]')
        page.click('[data-tab-id="provider:telegram"]')
        page.wait_for_selector("#tgCache")
        titles = page.locator(".channel-picker-title").all_text_contents()
        for label in ("DC 2 · Home", "DC 4 · Cross-DC", "DC 2 / DC 4 · Mixed", "DC unknown"):
            assert any(label in title for title in titles)
        if layout == "studio":
            with page.expect_response("**/telegram/media-dcs", timeout=15000) as check:
                page.click("#tgCheckDcs")
            assert check.value.ok
            page.locator(".channel-picker-title").filter(has_text="-10").filter(has_text="Mixed").first.wait_for()
        page.click("#tgCache")
        page.once("dialog", lambda d: d.dismiss())
        page.get_by_text("Clear cache", exact=True).click()
        assert path.exists()
        page.once("dialog", lambda d: d.accept())
        with page.expect_response(f"**/cancelled-cache/{jid}") as resp:
            page.get_by_text("Clear cache", exact=True).click()
        assert resp.value.ok and not path.exists()
