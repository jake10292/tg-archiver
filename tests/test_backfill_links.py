"""Tests for Telegram deep-link formatting, caption parsing, and link backfiller."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.backfill_links import backfill_backup_links
from app.crypto import CryptoManager
from app.db import Database
from app.telegram_links import (
    build_telegram_links,
    normalize_channel_short_id,
    parse_volume_caption,
)


def test_telegram_link_formatting() -> None:
    assert normalize_channel_short_id(-1001000000007) == "1000000007"
    assert normalize_channel_short_id("-1001000000005") == "1000000005"

    web_link, tg_link = build_telegram_links(-1001000000007, 112)
    assert web_link == "https://t.me/c/1000000007/112"
    assert tg_link == "tg://privatepost?channel=1000000007&post=112"


def test_parse_volume_caption() -> None:
    assert parse_volume_caption("Batch #0047 (backup_0047.7z.001)") == (47, "backup_0047.7z.001")
    assert parse_volume_caption("Batch #0001 (backup_0001.7z)") == (1, "backup_0001.7z")
    assert parse_volume_caption("Uploaded", filename="backup_0060.7z.002") == (60, "backup_0060.7z.002")
    assert parse_volume_caption("Channel created", filename=None) == (None, None)


class _FakeTelegramClient:
    def __init__(self, messages: list[SimpleNamespace]):
        self._messages = messages

    async def get_input_entity(self, target: int) -> int:
        return target

    async def get_dialogs(self) -> list:
        return []

    async def iter_messages(self, entity: int, reverse: bool = False):
        items = self._messages if reverse else list(reversed(self._messages))
        for m in items:
            yield m


@pytest.mark.asyncio
async def test_backfill_dry_run_and_live(tmp_path: Path) -> None:
    db = Database(tmp_path / "test.db", crypto=CryptoManager("k"))
    db.init_schema()
    with db.connect() as conn:
        b47 = db.get_or_create_batch(conn, 47, "backup_0047")
        db.ensure_volume(conn, b47, "backup_0047.7z.001", backup_channel_id=-1001000000007)
        db.ensure_volume(conn, b47, "backup_0047.7z.002", backup_channel_id=-1001000000007)

    dt = datetime(2026, 11, 20, 12, 0, 0, tzinfo=timezone.utc)
    fake_msgs = [
        SimpleNamespace(id=1, raw_text="", file=None, date=dt),
        SimpleNamespace(
            id=112,
            raw_text="Batch #0047 (backup_0047.7z.001)",
            file=SimpleNamespace(name="backup_0047.7z.001", size=1992294400),
            date=dt,
        ),
        SimpleNamespace(
            id=113,
            raw_text="Batch #0047 (backup_0047.7z.002)",
            file=SimpleNamespace(name="backup_0047.7z.002", size=1208360963),
            date=dt,
        ),
        SimpleNamespace(
            id=199,
            raw_text="Batch #0099 (backup_0099.7z.001)",
            file=SimpleNamespace(name="backup_0099.7z.001", size=100),
            date=dt,
        ),
    ]
    client = _FakeTelegramClient(fake_msgs)

    # Dry-run must not mutate DB
    dry_rep = await backfill_backup_links(client, db, -1001000000007, dry_run=True)
    assert dry_rep.dry_run is True
    assert dry_rep.messages_scanned == 4
    assert dry_rep.matched_volumes == 2
    assert dry_rep.updated_volumes == 2
    assert dry_rep.unmatched_channel_volumes == [(199, "backup_0099.7z.001")]
    assert db.stats()["volumes_linked"] == 0

    # Live run must persist links
    live_rep = await backfill_backup_links(client, db, -1001000000007, dry_run=False)
    assert live_rep.updated_volumes == 2
    assert db.stats()["volumes_linked"] == 2
    vols = db.get_all_volumes_map()
    assert vols["backup_0047.7z.001"]["web_link"] == "https://t.me/c/1000000007/112"
    assert vols["backup_0047.7z.002"]["tg_link"] == "tg://privatepost?channel=1000000007&post=113"

    # Re-run must report already_linked
    rerun_rep = await backfill_backup_links(client, db, -1001000000007, dry_run=False)
    assert rerun_rep.updated_volumes == 0
    assert rerun_rep.already_linked == 2
