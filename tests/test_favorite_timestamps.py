"""Favorite history on temporary databases and the isolated dashboard fixture."""

from datetime import datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from app.db import Database, SCHEMA_SQL
from app.server import create_app
from tests.test_pass2_ui_studio_and_classic import _DummyTgManager, _make_settings
from tests.test_ui_themes import _browser


def _legacy_db(tmp_path):
    db = Database(tmp_path / "archiver.db")
    with db.connect() as conn:
        conn.executescript(SCHEMA_SQL.replace("    favorited_at TEXT,\n", ""))
        assert "favorited_at" not in {r["name"] for r in conn.execute("PRAGMA table_info(archive_sets)")}
        for day, key in enumerate(["old", "old", "legacy1", "legacy2", "new", "other"], start=1):
            date = f"2025-01-{day:02d}"
            conn.execute("""
                INSERT INTO archive_sets(source_site, folder_name, set_group_key, is_favorite,
                                         post_date, created_at, search_tokens, caption)
                VALUES ('mega', ?, ?, ?, ?, ?, 'collection', 'collection')
            """, (f"item{day}", key, key.startswith("legacy"), date, date))
    db.init_schema()
    db.init_schema()
    return db


def test_migration_preserves_legacy_favorites_and_metadata_edits(tmp_path):
    db = _legacy_db(tmp_path)
    assert [i["set_group_key"] for i in db.search_sets(favorites_only=True)["items"]] == ["legacy2", "legacy1"]
    assert db.update_group_metadata("legacy1", caption="changed")["favorited_at"] is None
    assert db.set_group_favorite("legacy1", True)["favorited_at"] is None
    with db.connect() as conn:
        col, = [r for r in conn.execute("PRAGMA table_info(archive_sets)") if r["name"] == "favorited_at"]
        assert not col["notnull"]
        assert conn.execute("SELECT SUM(is_favorite) FROM archive_sets").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(favorited_at) FROM archive_sets").fetchone()[0] == 0


def test_timestamp_order_search_and_restar(tmp_path, monkeypatch):
    db = _legacy_db(tmp_path)
    app = create_app(settings=_make_settings(tmp_path), db=db, tg_manager=_DummyTgManager(), start_worker=False)
    with TestClient(app) as client:
        def favorite(key, enabled=True):
            r = client.post("/api/sets/favorite", json={"set_group_key": key, "is_favorite": enabled})
            assert r.status_code == 200
            return r.json()["favorited_at"]

        def listing(**params):
            r = client.get("/api/sets", params=params)
            assert r.status_code == 200
            return r.json()["items"]

        def keys(**params):
            return [i["set_group_key"] for i in listing(**params)]

        assert keys()[:2] == ["other", "new"]
        first = favorite("new")
        assert datetime.fromisoformat(first).utcoffset() == timedelta(0)
        # Exercise the actual POST route twice within one second without relying on clock resolution.
        second = (datetime.fromisoformat(first) + timedelta(microseconds=1)).isoformat()
        monkeypatch.setattr("app.db.utc_now_iso", lambda: second)
        assert favorite("old") == second
        assert favorite("new") == first
        assert db.update_group_metadata("old", caption="collection edited")["favorited_at"] == second
        expected = ["old", "new", "legacy2", "legacy1", "other"]
        assert keys(sort="favorited") == expected
        assert keys(sort="recently_favorited", q="collection") == expected
        assert keys(favorites_only=True) == expected[:-1]
        assert keys(sort="favorited", offset=1, limit=2) == expected[1:3]
        assert keys(grouped=False, favorites_only=True) == ["old", *expected[:-1]]
        items = listing(sort="recently_favorited")
        assert [i["favorited_at"] for i in items] == [second, first, None, None, None]
        assert {part["favorited_at"] for part in items[0]["parts"]} == {second}
        assert db.get_group_summary("old")["favorited_at"] == second
        assert favorite("new", False) is None
        assert "new" not in keys(favorites_only=True)
        third = (datetime.fromisoformat(second) + timedelta(seconds=1)).isoformat()
        monkeypatch.setattr("app.db.utc_now_iso", lambda: third)
        result = client.post("/api/sets/new/favorite", json={"is_favorite": True})
        assert result.json()["favorited_at"] == third
        assert keys(favorites_only=True)[:2] == ["new", "old"]
        db.init_schema()
        assert listing(sort="favorited")[0]["favorited_at"] == third


def test_bulk_and_filtered_multipart_favorites(tmp_path):
    db = _legacy_db(tmp_path)
    result = db.bulk_update_groups(["old", "new"], is_favorite=True)
    stamp, = {i["favorited_at"] for i in result["items"]}
    assert stamp and result["updated_rows"] == 3
    # A later part of the same set can match a search without being starred itself.
    with db.connect() as conn:
        conn.execute("""INSERT INTO archive_sets(source_site, folder_name, set_group_key, created_at, search_tokens)
                        VALUES ('mega','late','old','2025-02-01','supplement')""")
    match, = db.search_sets(query="supplement", favorites_only=True)["items"]
    assert match["is_favorite"] and match["favorited_at"] == stamp
    assert not db.search_sets(query="supplement", favorites_only=True, grouped=False)["items"]
    db.bulk_update_groups(["old", "new"], is_favorite=False)
    with db.connect() as conn:
        assert conn.execute("SELECT COUNT(favorited_at) FROM archive_sets").fetchone()[0] == 0


@pytest.mark.parametrize("layout,button", [("studio", ".stage-fav-btn"), ("classic", ".card-fav-header-btn")])
def test_favorite_order_and_indicator_in_gallery(tmp_path, layout, button):
    with _browser(tmp_path) as (page, url):
        db = Database(tmp_path / "archiver.db")
        with db.connect() as conn:
            conn.execute("UPDATE archive_sets SET is_favorite=1 WHERE source_site='telegram'")
        page.goto(url + "?grouped=1", wait_until="networkidle")
        page.click(f'[data-layout="{layout}"]')
        cards = page.locator(".set-card")
        new = page.locator('.set-card[data-group-key="mega:abc"]')
        old = page.locator('.set-card[data-group-key="mega:VOk123"]')
        legacy = page.locator('.set-card[data-group-key^="tg:"]')
        assert cards.first.get_attribute("data-group-key") == "mega:abc"
        page.select_option("#archiveSortSelect", "recently_favorited")
        page.wait_for_selector('.set-card:first-child[data-group-key^="tg:"]')
        assert legacy.locator(".favorite-date").count() == 0

        def star(card):
            with page.expect_response(lambda r: "/api/sets?" in r.url):
                card.locator(button).click()
            page.wait_for_function("""key => document.querySelector('.set-card').dataset.groupKey === key""",
                                   arg=card.get_attribute("data-group-key"))

        star(new)
        star(old)
        stamp = old.locator("time.favorite-date").get_attribute("datetime")
        assert "Favorited " in old.locator(".favorite-date").inner_text()
        assert stamp > new.locator(".favorite-date").get_attribute("datetime")
        page.select_option("#archiveSortSelect", "recently_added")
        page.wait_for_selector('.set-card:first-child[data-group-key="mega:abc"]')
        page.click("#favoritesOnlyBtn")
        page.wait_for_selector('.set-card:first-child[data-group-key="mega:VOk123"]')
        assert page.input_value("#archiveSortSelect") == "recently_favorited"
        page.reload(wait_until="networkidle")
        assert cards.first.get_attribute("data-group-key") == "mega:VOk123"
        old.locator(button).click()
        old.wait_for(state="detached")
        assert cards.count() == 2
        page.click("#favoritesOnlyBtn")
        old.wait_for()
        assert old.locator(".favorite-date").count() == 0
        page.select_option("#archiveSortSelect", "recently_favorited")
        page.wait_for_selector('.set-card:last-child[data-group-key="mega:VOk123"]')
        star(old)
        assert old.locator(".favorite-date").get_attribute("datetime") > stamp


def test_favorites_last_page_removal_in_lightbox(tmp_path):
    with _browser(tmp_path) as (page, url):
        db = Database(tmp_path / "archiver.db")
        db.set_group_favorite("mega:VOk123", True)
        db.set_group_favorite("tg:-1001000000005:501", True)
        page.goto(url + "?grouped=1&fav=1", wait_until="networkidle")
        assert page.input_value("#archiveSortSelect") == "recently_favorited"
        page.evaluate("async () => { state.limit = 1; state.offset = 1; await loadSets(); }")
        page.click('.set-card[data-group-key="mega:VOk123"] .stage-lightbox-btn')
        page.click("#lightboxFavBtn")
        page.wait_for_selector('.set-card[data-group-key^="tg:"]', state="attached")
        assert page.evaluate("state.offset") == 0
        page.keyboard.press("Escape")
        assert page.evaluate("document.activeElement.id") == "favoritesOnlyBtn"
