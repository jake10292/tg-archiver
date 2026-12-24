"""Historical Telegram Link Backfiller for BACKUP_CHANNEL."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from telethon import TelegramClient

from app.db import Database
from app.telegram_links import build_telegram_links, parse_volume_caption


@dataclass
class BackfillReport:
    dry_run: bool = True
    messages_scanned: int = 0
    volume_messages_found: int = 0
    matched_volumes: int = 0
    updated_volumes: int = 0
    already_linked: int = 0
    unmatched_channel_volumes: list[tuple[int, str]] = field(default_factory=list)
    missing_db_volumes: list[str] = field(default_factory=list)
    sample_links: list[dict[str, Any]] = field(default_factory=list)


async def backfill_backup_links(
    client: TelegramClient,
    db: Database,
    backup_channel_id: int,
    *,
    dry_run: bool = False,
) -> BackfillReport:
    """Scan `backup_channel_id` and map uploaded .7z volume messages to `archive_volumes`."""
    report = BackfillReport(dry_run=dry_run)
    existing_vols = db.get_all_volumes_map()

    try:
        entity = await client.get_input_entity(backup_channel_id)
    except ValueError:
        await client.get_dialogs()
        entity = await client.get_input_entity(backup_channel_id)

    matched_vol_names: set[str] = set()
    pending_updates: list[dict[str, Any]] = []

    async for msg in client.iter_messages(entity, reverse=True):
        report.messages_scanned += 1
        filename = getattr(getattr(msg, "file", None), "name", None)
        _batch_num, vol_name = parse_volume_caption(msg.raw_text, filename)
        if not vol_name:
            continue

        report.volume_messages_found += 1
        if vol_name not in existing_vols:
            report.unmatched_channel_volumes.append((msg.id, vol_name))
            continue

        matched_vol_names.add(vol_name)
        web_link, tg_link = build_telegram_links(backup_channel_id, msg.id)
        size_bytes = getattr(getattr(msg, "file", None), "size", None)
        uploaded_at = msg.date.isoformat() if getattr(msg, "date", None) else None

        existing = existing_vols[vol_name]
        if existing.get("telegram_msg_id") == msg.id and existing.get("web_link") == web_link:
            report.already_linked += 1
        else:
            pending_updates.append(
                {
                    "volume_name": vol_name,
                    "telegram_msg_id": msg.id,
                    "web_link": web_link,
                    "tg_link": tg_link,
                    "size_bytes": size_bytes,
                    "uploaded_at": uploaded_at,
                }
            )

        if len(report.sample_links) < 5:
            report.sample_links.append(
                {
                    "volume_name": vol_name,
                    "msg_id": msg.id,
                    "web_link": web_link,
                    "tg_link": tg_link,
                }
            )

    report.matched_volumes = len(matched_vol_names)

    if not dry_run and pending_updates:
        with db.connect() as conn:
            for item in pending_updates:
                cur = conn.execute(
                    """
                    UPDATE archive_volumes
                    SET backup_channel_id = ?,
                        telegram_msg_id = ?,
                        web_link = ?,
                        tg_link = ?,
                        size_bytes = COALESCE(?, size_bytes),
                        uploaded_at = COALESCE(?, uploaded_at)
                    WHERE volume_name = ?
                    """,
                    (
                        backup_channel_id,
                        item["telegram_msg_id"],
                        item["web_link"],
                        item["tg_link"],
                        item["size_bytes"],
                        item["uploaded_at"],
                        item["volume_name"],
                    ),
                )
                report.updated_volumes += cur.rowcount
    else:
        report.updated_volumes = len(pending_updates)

    # Check which DB volumes still have no link
    after_vols = db.get_all_volumes_map() if not dry_run else existing_vols
    for vol_name, row in after_vols.items():
        if dry_run:
            if vol_name not in matched_vol_names and not row.get("telegram_msg_id"):
                report.missing_db_volumes.append(vol_name)
        else:
            if not row.get("telegram_msg_id"):
                report.missing_db_volumes.append(vol_name)

    return report
