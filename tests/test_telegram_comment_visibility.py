"""Thread ingestion and Archive Browser visibility on synthetic data only."""

from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.db import Database
from app.providers.telegram import TelegramProvider
from app.server import create_app
from tests.test_fast_download import _make_doc_msg
from tests.test_pass2_ui_studio_and_classic import _DummyTgManager, _make_settings
from tests.test_reddit_provider import _make_ctx


@pytest.mark.asyncio
@pytest.mark.parametrize("filter_chatter", [True, False])
async def test_text_replies_are_deduplicated_without_archive_rows(tmp_path, filter_chatter):
    ctx = _make_ctx(tmp_path, [])
    ctx.destination = "local"
    channel, discussion = -100123, -100456
    ctx.db.upsert_telegram_channel(channel, last_msg_id=8)
    parent = _make_doc_msg(9, 6)
    parent.chat_id = channel
    parent.raw_text = "#Alice refcodeParent123 https://mega.nz/file/parent"
    parent.replies = SimpleNamespace(comments=True, replies=517)
    texts = ["6", "#Alice", "long message " * 10, "refcodeParent123",
             "https://mega.nz/file/parent", ""]
    replies = []
    for i in range(516):
        reply = _make_doc_msg(100 + i, 6)
        reply.chat_id = discussion
        reply.document = reply.media = None
        reply.raw_text = texts[i % len(texts)]
        replies.append(reply)
    media = _make_doc_msg(616, 6)
    media.chat_id, media.raw_text = discussion, ""
    replies.append(media)
    downloads = []

    class Client:
        async def get_input_entity(self, ch):
            return ch

        async def get_entity(self, ch):
            return SimpleNamespace(id=ch, title="Thread")

        async def iter_messages(self, entity, reply_to=None, **kwargs):
            for msg in (replies if reply_to == parent.id else [parent]):
                yield msg

        async def download_media(self, item, *, file, progress_callback):
            downloads.append(item.id)
            Path(file).write_bytes(b"abcdef")
            progress_callback(6, 6)
            return file

    @asynccontextmanager
    async def acquire():
        yield Client()

    ctx.tg_manager = SimpleNamespace(acquire=acquire)
    params = dict(action="sync_channel", channel_id=channel, fetch_comments=True,
                  smart_ai_assist=False, skip_promo_chatter=filter_chatter)
    for _ in range(2):
        ctx.db.upsert_telegram_channel(channel, last_msg_id=8)
        await TelegramProvider().run_job(ctx, params, None)
        assert sorted(downloads) == [9, 616]
        assert ctx.db.get_telegram_channel(channel)["last_msg_id"] == 9
        assert ctx.db.get_archived_telegram_msg_keys(channel) == {
            (channel, 9), *((discussion, r.id) for r in replies)
        }
        with ctx.db.connect() as conn:
            rows = conn.execute("SELECT first_msg_id, file_count, is_comment FROM archive_sets ORDER BY id")
            assert [tuple(r) for r in rows] == [(9, 1, 0), (616, 1, 1)]
            assert conn.execute("""
                SELECT COUNT(*) FROM archived_telegram_messages
                WHERE chat_id=? AND parent_msg_id=9 AND batch_id IS NULL AND folder_name=''
            """, (discussion,)).fetchone()[0] == 516

    # A new standalone destination is preserved once, even on a re-scan.
    for i in (617, 618):
        replies.append(SimpleNamespace(id=i, chat_id=discussion, date=media.date,
                                       raw_text="https://mega.nz/file/other", photo=None, document=None))
    ctx.db.upsert_telegram_channel(channel, last_msg_id=8)
    await TelegramProvider().run_job(ctx, params, None)
    with ctx.db.connect() as conn:
        assert [r[0] for r in conn.execute("SELECT first_msg_id FROM archive_sets WHERE file_count=0")] == [617]
    assert {(discussion, 617), (discussion, 618)} <= ctx.db.get_archived_telegram_msg_keys(channel)


def test_browser_filters_legacy_replies_before_search_paging_and_grouping(tmp_path):
    db = Database(tmp_path / "archiver.db")
    db.init_schema()
    with db.connect() as conn:
        def insert(i, group, files, comment, term, star=False):
            conn.execute("""
                INSERT INTO archive_sets(source_site, source_channel_id, folder_name, set_group_key,
                    first_msg_id, last_msg_id, file_count, is_comment, caption, search_tokens,
                    created_at, post_date, is_favorite, favorited_at)
                VALUES ('telegram', -100123, ?, ?, ?, ?, ?, ?, ?, ?, '2026-01-01', '2026-01-01', ?, ?)
            """, (str(i), group, i, i, files, comment, term, term, star, "2026-01-02" if star else None))

        insert(1, "thread", 1, False, "parent")
        insert(2, "thread", 2, True, "gallery", True)
        insert(3, "main", 0, False, "metadata")
        for i in range(4, 520):
            insert(i, "thread" if i % 2 else "ghost", 0, True, "noise", True)

    app = create_app(settings=_make_settings(tmp_path), db=db, tg_manager=_DummyTgManager(), start_worker=False)
    with TestClient(app) as client:
        def listing(**params):
            res = client.get("/api/sets", params=params)
            assert res.status_code == 200
            return res.json()

        pages = [listing(grouped=False, offset=i, limit=2) for i in (0, 2, 4)]
        assert [p["total"] for p in pages] == [3, 3, 3]
        assert [len(p["items"]) for p in pages] == [2, 1, 0]
        assert listing()["total"] == 2
        assert listing(q="noise")["total"] == listing(grouped=False, q="noise")["total"] == 0
        assert listing(grouped=False, q="gallery")["total"] == 1
        assert listing(grouped=False, favorites_only=True)["total"] == 1
        assert listing(sort="recently_favorited")["items"][0]["set_group_key"] == "thread"
        card, = listing(q="parent", favorites_only=True)["items"]
        assert card["part_count"] == len(card["parts"]) == 2
        assert card["total_files"] == 3
        facets = db.facets()
        assert (facets["total_sets"], facets["total_grouped_sets"]) == (3, 2)
        assert (facets["favorites_rows_count"], facets["favorites_count"]) == (1, 1)
        stats = db.stats()
        assert stats["archive_sets"] == stats["local_sets_count"] == 3
        with db.connect() as conn:
            assert conn.execute("SELECT COUNT(*) FROM archive_sets").fetchone()[0] == 519
