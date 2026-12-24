"""Folder restoration, File Drop restarts and browser re-selection, all offline."""
import asyncio
import io
import shutil
import subprocess
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from PIL import Image

from app import archiver_core
from app.server import create_app
from tests.test_pass2_ui_studio_and_classic import _make_settings, _run_test_server
from tests.test_phase3_worker_ws import _FakeTgManager


def make_app(tmp_path, worker=False):
    cfg = _make_settings(tmp_path, max_batch_mb=1, max_bundle_mb=3)
    return create_app(settings=cfg, tg_manager=_FakeTgManager(cfg.staging_dir), start_worker=worker)


def selection(files, dirs=()):
    return {"files": [{"path": name, "size": len(data), "modified": 123} for name, data in files.items()],
            "directories": list(dirs)}


def send(client, uid, name, data, offset=0):
    return client.put(f"/api/uploads/{uid}/chunk", params={"relpath": name, "offset": offset}, content=data)


def test_bulk_real_encrypted_restore_and_browser_cards(tmp_path, monkeypatch):
    app = make_app(tmp_path, True)
    cfg = app.state.settings
    out = tmp_path / "restored"
    img = io.BytesIO()
    Image.new("RGB", (40, 40), "red").save(img, "PNG")
    files = {"Café 🎵/a.png": img.getvalue(), "Café 🎵/info.txt": b"keep this",
             "Café 🎵/A/001.png": img.getvalue(), "Café 🎵/A/big.dat": bytes(1024**2),
             "Café 🎵/A/empty": b"", "Café 🎵/B/ spaces # + %.txt ": b"exact"}
    payload = selection(files, ["Café 🎵/empty/leaf"])
    volumes = []

    async def transfer(*, vol, client, **kwargs):
        assert not list(cfg.staging_dir.glob("job_*/*"))
        volumes.append(shutil.copy2(vol, tmp_path / vol.name))
        return SimpleNamespace(id=len(volumes) + 400), client

    monkeypatch.setattr(archiver_core, "upload_volume_with_watchdog", transfer)
    with TestClient(app) as client:
        plan = client.post("/api/bulk", json=payload).json()
        assert plan["count"] == 3
        key = plan["id"]
        route = f"/api/bulk/{key}/next"
        for index in range(plan["count"]):
            step = client.post(route).json()
            assert step["index"] == index
            uid = step["upload_id"]
            for name in step["paths"]:
                assert send(client, uid, name, files[name]).is_success
            job = client.post(f"/api/uploads/{uid}/complete").json()["job"]
            for _ in range(150):
                job = app.state.db.get_job(job["id"])
                if job["status"] not in ("queued", "running"):
                    break
                time.sleep(.05)
            assert job["status"] == "completed", job["error_text"]
            assert job["params"]["bulk_receipt"] == job["progress"]["batch_num"]
        assert client.post(route).json()["complete"]
        assert not list((tmp_path / "upload_inbox").iterdir())
        assert client.get("/api/bulk").json()[0]["completed"] == 3
        inv = client.get(f"/api/bulk/{key}/inventory").json()
        assert set(inv["directories"]) == {"Café 🎵", "Café 🎵/A", "Café 🎵/B", "Café 🎵/empty", "Café 🎵/empty/leaf"}
        with app.state.db.connect() as conn:
            cards = conn.execute("""SELECT folder_name, COUNT(DISTINCT set_group_key), SUM(file_count)
                                    FROM archive_sets GROUP BY folder_name ORDER BY folder_name""")
            assert [tuple(r) for r in cards] == [("Café 🎵", 1, 2), ("Café 🎵/A", 1, 3), ("Café 🎵/B", 1, 1)]
            assert conn.execute("SELECT COUNT(*) FROM archive_set_thumbs").fetchone()[0] == 2
    assert len(volumes) == 3
    for vol in volumes:
        subprocess.run(["7z", "x", "-aos", f"-o{out}", f"-p{cfg.zip_password}", str(vol)],
                       check=True, capture_output=True)
    for name, data in files.items():
        assert (out / name).read_bytes() == data
    assert (out / "Café 🎵/empty/leaf").is_dir()
    assert {p.relative_to(out).as_posix() for p in out.rglob("*") if p.is_file()} == (
        set(files) | {"Café 🎵/A/info.txt", "Café 🎵/B/info.txt"})


def test_restart_partial_replay_and_lost_completion(tmp_path):
    payload = selection({"root/a": b"abc", "root/b": b"de"})
    with TestClient(make_app(tmp_path)) as client:
        plan = client.post("/api/bulk", json=payload).json()
        route = f"/api/bulk/{plan['id']}/next"
        uid = client.post(route).json()["upload_id"]
        assert send(client, uid, "root/../a", b"a").status_code == 400
        assert send(client, uid, "root/a", b"abcd").status_code == 409
        assert send(client, uid, "root/a", b"ab").is_success
    app = make_app(tmp_path)
    with TestClient(app) as client:
        payload["files"].reverse()
        assert client.post("/api/bulk", json=payload).json() == plan
        assert client.post(route).json()["session"]["offsets"] == {"root/a": 2}
        assert send(client, uid, "root/a", b"xy").status_code == 409
        assert send(client, uid, "root/a", b"bc", 1).is_success
        assert client.post(f"/api/uploads/{uid}/complete").status_code == 409
        assert send(client, uid, "root/b", b"de").is_success
        # Crash after moving the files, before the queue insert.
        directory = app.state.settings.staging_dir / f"upload_{uid}"
        inbox = tmp_path / "upload_inbox" / directory.name
        inbox.parent.mkdir(exist_ok=True)
        directory.rename(inbox)
        assert client.post(route).json()["session"]["received_bytes"] == 5
        job = client.post(f"/api/uploads/{uid}/complete").json()["job"]
        assert client.post(route).json()["job"]["id"] == job["id"]
        app.state.db.update_job(job["id"], status="failed")
        assert client.post(route).json()["job"]["status"] == "failed"
        assert len(app.state.db.list_jobs()) == 1


@pytest.mark.parametrize("names", [["../a"], ["root/../a"], ["root//nested"], ["/root/file"], ["root\\a"],
                                    ["a"], ["a/b", "b/c"], ["a/b", "a/b/c"]])
def test_reject_ambiguous_layouts(tmp_path, names):
    with TestClient(make_app(tmp_path)) as client:
        assert client.post("/api/bulk", json=selection(dict.fromkeys(names, b""))).status_code == 400


def test_bulk_guards_and_oversize(tmp_path, monkeypatch):
    with TestClient(make_app(tmp_path)) as client:
        payload = selection({"a/file": b"a"})
        payload["files"][0]["size"] = 4 * 1024**2
        assert client.post("/api/bulk", json=payload).status_code == 400
        payload["files"][0]["size"] = 2 * 1024**2
        plan = client.post("/api/bulk", json=payload).json()
        assert plan["count"] == 1
        monkeypatch.setattr("app.server.get_free_disk_gb", lambda _: 0.011)
        assert client.post(f"/api/bulk/{plan['id']}/next").status_code == 507
        assert not list((tmp_path / "temp_staging").glob("upload_*"))


def test_bulk_lookahead_disk_and_retry(tmp_path, monkeypatch):
    app = make_app(tmp_path)
    data = bytes(1024**2)
    with TestClient(app) as client:
        plan = client.post("/api/bulk", json=selection({"root/a": data, "root/b": data, "root/c": b"c"})).json()
        assert plan["count"] == 3
        route = f"/api/bulk/{plan['id']}/next"
        ahead = route + "?overlap=true"
        first = client.post(ahead).json()["upload_id"]
        assert send(client, first, "root/a", data).is_success
        job_id = client.post(f"/api/uploads/{first}/complete").json()["job"]["id"]
        db = app.state.db
        assert client.post(ahead).json()["job"]["status"] == "queued"
        db.update_job(job_id, status="running", progress={"stage": "packing"})
        assert client.post(ahead).json()["index"] == 0
        db.update_job(job_id, progress={"stage": "uploading"})
        assert client.post(route).json()["index"] == 0  # older clients wait
        with monkeypatch.context() as patch:
            pause = AsyncMock()
            patch.setattr(app.state.worker, "pause_for_low_disk", pause)
            patch.setattr("app.server.get_free_disk_gb", lambda _: 0.0105)
            assert client.post(ahead).json()["wait_for_space"]
            assert not list(app.state.settings.staging_dir.glob("upload_*"))
            assert db.get_job(job_id)["status"] == "running"
            pause.assert_not_awaited()
            patch.setattr("app.server.get_free_disk_gb", lambda _: 0.009)
            assert client.post(ahead).status_code == 507
            pause.assert_awaited_once()
        step = client.post(ahead).json()
        assert step["done"] == 0 and step["index"] == 1
        assert step["previous"]["job"]["id"] == job_id
        uid = step["upload_id"]
        assert send(client, uid, "root/b", data[:10]).is_success
        db.update_job(job_id, status="failed")
        assert send(client, uid, "root/b", data[10:], 10).status_code == 409
        assert client.post(ahead).json()["job"]["status"] == "failed"

    app = make_app(tmp_path)
    with TestClient(app) as client:
        app.state.db.retry_job(job_id)
        assert client.post(ahead).json()["index"] == 0
        app.state.db.update_job(job_id, status="running", progress={"stage": "uploading"})
        step = client.post(ahead).json()
        assert step["upload_id"] == uid
        assert step["session"]["offsets"] == {"root/b": 10}
        assert send(client, uid, "root/b", data[10:], 10).is_success
        assert client.post(f"/api/uploads/{uid}/complete").status_code == 409
        assert client.post(ahead).json()["upload_id"] == uid
        assert len(app.state.db.list_jobs()) == 1


def test_browser_stages_one_batch_during_telegram_send(tmp_path, monkeypatch):
    from playwright.sync_api import sync_playwright
    from tests import test_pass2_ui_studio_and_classic as fixture

    folder = tmp_path / "Example"
    folder.mkdir()
    for name in ("a", "b", "c"):
        (folder / name).write_bytes(name.encode() * 1024**2)
    monkeypatch.setenv("MAX_BATCH_MB", "1")
    release = threading.Event()
    sending = threading.Event()

    def with_worker(*, settings, db, **kwargs):
        tg = _FakeTgManager(settings.staging_dir)
        send_file = tg.client.send_file

        async def hold_first(*args, **kw):
            if not sending.is_set():
                sending.set()
                assert await asyncio.to_thread(release.wait, 20)
            return await send_file(*args, **kw)

        tg.client.send_file = hold_first
        return create_app(settings=settings, db=db, tg_manager=tg, start_worker=True)

    monkeypatch.setattr(fixture, "create_app", with_worker)
    with _run_test_server(tmp_path) as (url, cfg, db, _), sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, executable_path=cfg.playwright_chromium_path or None,
                                     args=["--no-sandbox", "--disable-dev-shm-usage"])
        try:
            page = browser.new_page()
            page.goto(url, wait_until="networkidle")
            page.evaluate('document.querySelector("[data-mode=bulk]").click()')
            page.set_input_files("#dropFolderInput", folder)
            page.wait_for_function("state.dropFiles.length === 3")
            page.evaluate("() => {startChunkedUpload()}")
            assert sending.wait(10)
            page.wait_for_function("document.querySelector('#dropProgressText').textContent.includes('Saved on server')",
                                   timeout=10000)
            assert "PC batch 2/3" in page.text_content("#dropProgressText")
            jobs = [j for j in db.list_jobs() if j["site_key"] == "upload"]
            assert len(jobs) == 1 and jobs[0]["status"] == "running"
            staged, = cfg.staging_dir.glob("upload_*")
            assert (staged / "files/Example/b").read_bytes() == (folder / "b").read_bytes()
            assert not list(cfg.staging_dir.rglob("c"))
            release.set()
            page.wait_for_function("!state.uploadAbort", timeout=20000)
            assert "Archived all 3 batches" in page.text_content("#dropProgressText")
            jobs = [j for j in db.list_jobs() if j["site_key"] == "upload"]
            assert sorted(j["params"]["bulk_index"] for j in jobs) == [0, 1, 2]
            assert all(j["status"] == "completed" for j in jobs)
            assert not list((tmp_path / "upload_inbox").iterdir())
        finally:
            release.set()
            browser.close()


def test_browser_lost_ack_reselect_folder(tmp_path):
    from playwright.sync_api import sync_playwright

    folder = tmp_path / "Example"
    folder.mkdir()
    (folder / "item.txt").write_bytes(b"hello")
    with _run_test_server(tmp_path) as (url, cfg, db, _), sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, executable_path=cfg.playwright_chromium_path or None,
                                     args=["--no-sandbox", "--disable-dev-shm-usage"])
        try:
            page = browser.new_page()
            page.goto(url, wait_until="networkidle")
            chunks = []

            def lose_ack(route):
                chunks.append(route.request.url)
                route.fetch()
                route.abort()

            page.route("**/api/uploads/*/chunk?*", lose_ack)
            for attempt in range(2):
                page.evaluate('document.querySelector("[data-mode=bulk]").click()')
                page.set_input_files("#dropFolderInput", folder)
                page.wait_for_function("state.dropFiles.length === 1")
                page.evaluate("() => {startChunkedUpload()}")
                if not attempt:
                    page.wait_for_function("!state.uploadAbort")
                    assert "Resume" in page.inner_text("#startUploadBtn")
                    page.reload(wait_until="networkidle")
                else:
                    page.wait_for_function("document.querySelector('#dropProgressText').textContent.includes('Job #')",
                                           timeout=5000)
                    page.evaluate("state.uploadAbort.abort()")
                    assert len(chunks) == 1
                    assert next((tmp_path / "upload_inbox").rglob("item.txt")).read_bytes() == b"hello"
        finally:
            browser.close()


def test_sixty_gib_plan_only_admits_one_batch(tmp_path, monkeypatch):
    cfg = _make_settings(tmp_path, max_batch_mb=1750, disk_guard_min_free_gb=15)
    app = create_app(settings=cfg, tg_manager=_FakeTgManager(cfg.staging_dir), start_worker=False)
    monkeypatch.setattr("app.server.get_free_disk_gb", lambda _: 20)
    files = [{"path": f"Root/photo/{i:04}.bin", "size": 256 * 1024**2, "modified": i} for i in range(240)]
    with TestClient(app) as client:
        plan = client.post("/api/bulk", json={"files": files}).json()
        assert plan["count"] == 40
        step = client.post(f"/api/bulk/{plan['id']}/next").json()
        assert step["bytes"] == 1536 * 1024**2
        assert len(list(cfg.staging_dir.glob("upload_*"))) == 1
        assert client.post(f"/api/bulk/{plan['id']}/next").json() == step


def test_committed_batch_not_resent_after_csv_failure(tmp_path, monkeypatch):
    app = make_app(tmp_path, True)
    sent = []
    export = archiver_core.export_master_index_csv

    async def transfer(*, vol, client, **kwargs):
        sent.append(vol.name)
        return SimpleNamespace(id=501), client

    def fail(*args):
        raise OSError("interrupted CSV")

    monkeypatch.setattr(archiver_core, "upload_volume_with_watchdog", transfer)
    monkeypatch.setattr(archiver_core, "export_master_index_csv", fail)
    with TestClient(app) as client:
        plan = client.post("/api/bulk", json=selection({"original/file.txt": b"abc"})).json()
        route = f"/api/bulk/{plan['id']}/next"
        uid = client.post(route).json()["upload_id"]
        assert send(client, uid, "original/file.txt", b"abc").is_success
        job = client.post(f"/api/uploads/{uid}/complete").json()["job"]
        for status in ("failed", "completed"):
            for _ in range(150):
                if app.state.db.get_job(job["id"])["status"] == status:
                    break
                time.sleep(.05)
            assert app.state.db.get_job(job["id"])["status"] == status
            if status == "failed":
                assert client.post(route).json()["job"]["status"] == status
                monkeypatch.setattr(archiver_core, "export_master_index_csv", export)
                assert client.post(f"/api/jobs/{job['id']}/retry").is_success
        assert client.post(route).json()["complete"]
        assert len(sent) == 1
        assert "original" in app.state.settings.index_csv_path.read_text()
