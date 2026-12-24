"""Isolated reading tracker API, backup adapter and browser regressions."""
import io
import sqlite3
import zipfile
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from app.server import create_app
from tests.test_pass2_ui_studio_and_classic import _make_settings, _DummyTgManager
from tests.test_ui_themes import _browser


@pytest.fixture
def client(tmp_path):
    app = create_app(_make_settings(tmp_path), tg_manager=_DummyTgManager(), start_worker=False)
    with TestClient(app) as client:
        yield client


def test_reading_crud_filters_and_revisions(client):
    api = "/api/reading"
    x = client.post(api, json={"title": "  Star   Straße  ", "chapter": 42.5, "status": "reading",
                               "latest": 60, "tags": "Historía", "aliases": "Galaxy"}).json()
    assert client.post(api, json={"title": "Star STRASSE"}).status_code == 409
    y = client.post(api, json={"title": "Zen", "rating": 8}).json()
    assert client.get(api + "?size=1&sort=rating").json()["items"] == [y]
    assert client.get(api + "?q=HISTORÍA&behind=true").json()["items"] == [x]
    assert client.get(api + "?status=waiting&q=galaxy").json()["total"] == 0
    assert client.get(api + "?status=waiting").json()["counts"] == {"waiting": 1, "reading": 1}
    path = f"{api}/{x['id']}?revision=1"
    assert client.put(path, json={"title": "Zen"}).status_code == 409
    assert client.put(path, json={"title": "New", "status": "dropped"}).json()["revision"] == 2
    assert client.delete(path).status_code == 409
    assert client.delete(path[:-1] + "2").status_code == 200
    assert client.delete(path).status_code == 404
    for bad in ({"title": " "}, {"title": "Ok", "url": "javascript:alert(1)"},
                {"title": "Ok", "chapter": -1}, {"title": "Ok", "status": "unknown"},
                {"title": "Ok", "chapter": 12, "latest": 11}, {"title": "Ok", "rating": 11}):
        assert client.post(api, json=bad).status_code == 422
    assert client.get(api).json()["items"] == [y]


def test_comick_preview_merge_export_and_replay(client):
    content = ('\ufeffhid,title,type,rating,read,last_read,synonyms,mal,anilist,mangaupdates\r\n'
               'id,"A, B",Reading,9,56.5,2025-37-09,"α,β",https://example.org/1,,\r\n'
               'id2,Two,Plan to Read,,,0000:00:00,,,,\r\n'
               'id3,Three,Completed,,45,2025-12-01,,,,\r\n'
               'id4,two,Reading,,11,,,,,\r\n'
               'id5,Four,Dropped,,bad,,,,,\r\n')
    api = "/api/reading"
    client.post(api, json={"title": "a, b", "chapter": 4, "status": "on_hold", "notes": "Remember"})
    result = client.post(api + "/preview?format=csv", content=content).json()
    assert result["existing"] == result["duplicates"] == result["invalid_dates"] == result["skipped"] == 1
    assert client.get(api).json()["total"] == 1
    entries = result["items"]
    assert [e["status"] for e in entries] == ["reading", "reading", "read"]
    assert entries[0]["aliases"] == "α,β" and entries[0]["last_read"] is None
    assert client.post(api + "/import", json=entries).json() == {"added": 2, "updated": 0, "unchanged": 1}
    assert client.get(api + "?q=Remember").json()["items"][0]["chapter"] == 4
    assert client.post(api + "/import?merge=true", json=entries).json()["updated"] == 1
    assert client.post(api + "/import?merge=true", json=entries).json()["unchanged"] == 3
    row = client.get(api + "?q=Remember").json()["items"][0]
    assert (row["chapter"], row["status"], row["url"]) == (56.5, "on_hold", "https://example.org/1")
    exported = client.get(api + "/export")
    again = client.post(api + "/preview?format=json", content=exported.content).json()
    assert again["items"] == exported.json()
    assert client.post(api + "/import", json=[{"title": "Fresh"}, {"title": ""}]).status_code == 422
    assert client.get(api).json()["total"] == 3


def _zip(name, data):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(name, data)
        z.writestr("../ignored", b"ignored")
    return out.getvalue()


def test_tachimanga_library_only(client):
    with sqlite3.connect(":memory:") as con:
        con.executescript("""
            CREATE TABLE Manga(id,title,in_library,real_url,author,genre,memo);
            CREATE TABLE Chapter(manga,chapter_number,read,last_read_at);
            CREATE TABLE Category(id,name,is_delete);
            CREATE TABLE CategoryManga(id,manga,category);
            INSERT INTO Manga VALUES (1,'Library',1,'https://example.org/book','A','Fiction','Notes'),
              (2,'Cached',0,NULL,NULL,NULL,NULL), (3,'Finished',1,NULL,NULL,NULL,NULL),
              (4,'Later',1,NULL,NULL,NULL,NULL);
            INSERT INTO Chapter VALUES (1,3.5,1,1735689600),(1,8,0,0),(1,3.5,1,0),(3,-1,1,0);
            INSERT INTO Category VALUES (1,'read',0);
            INSERT INTO CategoryManga VALUES (1,3,1);
        """)
        raw = con.serialize()
    data = _zip("contents.zip", _zip("tachimanga.db", raw))
    path = "/api/reading/preview?format=tmb"
    response = client.post(path, content=data)
    a, b, c = response.json()["items"]
    assert (a["chapter"], a["latest"], a["last_read"], a["status"]) == (3.5, 8, "2025-01-01", "reading")
    assert b["chapter"] == 1 and b["status"] == "read"
    assert c["chapter"] == 0 and c["status"] == "waiting"
    for bad in (b"oops", _zip("other", b""), _zip("contents.zip", _zip("tachimanga.db", b"oops"))):
        assert client.post(path, content=bad).status_code == 422
    assert client.get("/api/reading").json()["total"] == 0


def test_formats_and_limits(client, monkeypatch):
    path = "/api/reading/preview?format="
    for kind, data in (("txt", "First\n\nSecond"), ("tsv", "title\tchapter\nFirst\t0\nSecond\t2"),
                       ("json", '["First", {"title":"Second"}]')):
        result = client.post(path + kind, content=data).json()
        assert [item["title"] for item in result["items"]] == ["First", "Second"]
    for data in (b"\xff", b"title\n", b'title\n"oops', b"wrong\n1"):
        assert client.post(path + "csv", content=data).status_code == 422
    monkeypatch.setattr("app.reading.MAX_LIST_BYTES", 5)
    assert client.post(path + "txt", content=b"123456").status_code == 413
    assert client.post("/api/reading/import", content=b"123456").status_code == 413


def test_reading_disk_guard(tmp_path, monkeypatch):
    alarm = AsyncMock()
    monkeypatch.setattr("app.worker.JobQueueManager.pause_for_low_disk", alarm)
    app = create_app(_make_settings(tmp_path, disk_guard_min_free_gb=10**7),
                     tg_manager=_DummyTgManager(), start_worker=False)
    with TestClient(app) as client:
        assert client.post("/api/reading/preview?format=txt", content="A").status_code == 507
        alarm.assert_awaited_once()
        assert client.get("/api/reading").json()["total"] == 0


def test_reading_tracker_layouts_and_import(tmp_path):
    with _browser(tmp_path) as (page, url):
        page.goto(url, wait_until="networkidle")
        page.click('[data-tab-id="reading"]')
        page.click("#rtAdd")
        page.fill('#rtForm [name="title"]', "Moon")
        page.fill('#rtForm [name="chapter"]', "6.5")
        page.fill('#rtForm [name="latest"]', "30")
        page.click("#rtSave")
        page.click(".rt-plus")
        page.wait_for_selector(".rt-progress b:text-is('7.5')")
        assert page.input_value(".rt-row select") == "reading"
        page.select_option(".rt-row select", "on_hold")
        page.wait_for_selector('.rt-row[data-status="on_hold"]')
        page.click('#layoutModeSeg [data-layout="classic"]')
        page.reload(wait_until="networkidle")
        page.wait_for_selector('.rt-row[data-status="on_hold"]')
        page.set_viewport_size({"width": 390, "height": 844})
        page.click("#rtImport")
        page.set_input_files("#rtFile", {"name": "titles.txt", "mimeType": "text/plain",
                                         "buffer": b"Moon\nStars <img src=x onerror=alert()>\n"})
        page.wait_for_selector("#rtReview")
        assert "1 new" in page.inner_text("#rtReport")
        page.click("#rtConfirm")
        page.wait_for_selector(".rt-row:nth-of-type(2)")
        assert not page.locator("#rtList img").count()
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        page.fill("#rtSearch", "stars")
        page.wait_for_function("document.querySelectorAll('.rt-row').length === 1")
        page.click(".rt-title")
        page.fill('#rtForm [name="notes"]', "Bookmark")
        page.click("#rtSave")
        page.wait_for_selector(".rt-details button")
        page.click('[data-tab-id="archive"]')
        page.wait_for_selector(".set-card")
