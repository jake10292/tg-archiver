"""Idempotent migration from legacy CSV/JSON files into archiver.db + CSV backup exporter."""

from __future__ import annotations

import csv
import fcntl
import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO

from app.config import Settings, load_settings
from app.crypto import CryptoManager
from app.db import (
    Database,
    extract_parent_info,
    extract_refcode,
    extract_tags_from_caption,
    parse_batch_num,
    tokenize_for_fts,
    utc_now_iso,
)

CSV_FIELDS = [
    "archive_files",
    "post_date",
    "first_msg_id",
    "last_msg_id",
    "file_count",
    "folder_name",
    "caption",
    "creator_name",
    "all_tags",
    "catalog_caption",
]


@dataclass
class MigrationReport:
    csv_rows_read: int = 0
    sets_inserted: int = 0
    sets_updated: int = 0
    batches_created: int = 0
    volumes_created: int = 0
    parent_cache_inserted: int = 0
    last_msg_id: int = 0
    next_batch_num: int = 1


def _build_range_lookup(rows: list[dict[str, str]]) -> list[tuple[int, int, int]]:
    """Build sorted (first_msg_id, last_msg_id, first_msg_id) intervals for parent resolution."""
    intervals: list[tuple[int, int, int]] = []
    for r in rows:
        try:
            f_id = int(r.get("first_msg_id") or 0)
            l_id = int(r.get("last_msg_id") or 0)
        except ValueError:
            continue
        if f_id > 0 and l_id >= f_id:
            intervals.append((f_id, l_id, f_id))
    intervals.sort()
    return intervals


def _resolve_root_msg_id(parent_id: int, intervals: list[tuple[int, int, int]]) -> int:
    for f_id, l_id, root_id in intervals:
        if f_id <= parent_id <= l_id:
            return root_id
        if f_id > parent_id:
            break
    return parent_id


def run_migration(settings: Settings, db: Database) -> MigrationReport:
    """Migrate progress.json, parent_cache.json, and master_index.csv idempotently into SQLite."""
    db.init_schema()
    report = MigrationReport()
    now = utc_now_iso()

    # 1. Register core Telegram channels & progress.json
    prog_last_msg = 0
    prog_batch_num = 1
    if settings.progress_json_path.exists():
        prog_data = json.loads(settings.progress_json_path.read_text(encoding="utf-8"))
        prog_last_msg = int(prog_data.get("last_msg_id") or 0)
        prog_batch_num = int(prog_data.get("batch_num") or 1)

    existing_ch = db.get_telegram_channel(settings.source_channel)
    effective_last_msg = max(
        prog_last_msg, existing_ch["last_msg_id"] if existing_ch else 0
    )
    db.upsert_telegram_channel(
        channel_id=settings.source_channel,
        title="Primary Source Channel",
        role="source",
        last_msg_id=effective_last_msg,
        caption_at_end=settings.caption_at_end,
        fetch_comments=settings.fetch_channel_comments,
        concurrent_downloads=settings.concurrent_downloads,
        catalog_channel_id=settings.catalog_channel,
    )
    db.upsert_telegram_channel(
        channel_id=settings.catalog_channel,
        title="Catalog / Hashtag Mapping Channel",
        role="catalog",
        last_msg_id=0,
    )
    db.upsert_telegram_channel(
        channel_id=settings.backup_channel,
        title="Encrypted Backup Archive Channel",
        role="backup",
        last_msg_id=0,
    )

    existing_next_batch = int(db.get_setting("next_batch_num", "1") or 1)
    effective_next_batch = max(prog_batch_num, existing_next_batch)
    db.set_setting("next_batch_num", str(effective_next_batch))
    report.last_msg_id = effective_last_msg
    report.next_batch_num = effective_next_batch

    # 2. Migrate parent_cache.json
    if settings.parent_cache_json_path.exists():
        raw_cache = json.loads(
            settings.parent_cache_json_path.read_text(encoding="utf-8")
        )
        cache_rows = []
        for k, v in raw_cache.items():
            try:
                mid = int(k)
            except (TypeError, ValueError):
                continue
            cache_rows.append((settings.source_channel, mid, str(v or "")))

        with db.connect() as conn:
            before = conn.execute("SELECT COUNT(*) FROM parent_cache").fetchone()[0]
            conn.executemany(
                """
                INSERT INTO parent_cache(channel_id, msg_id, text)
                VALUES (?, ?, ?)
                ON CONFLICT(channel_id, msg_id) DO NOTHING
                """,
                cache_rows,
            )
            after = conn.execute("SELECT COUNT(*) FROM parent_cache").fetchone()[0]
            report.parent_cache_inserted = after - before

    # 3. Migrate master_index.csv
    if settings.index_csv_path.exists():
        with settings.index_csv_path.open("r", newline="", encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
        report.csv_rows_read = len(rows)
        intervals = _build_range_lookup(rows)

        with db.connect() as conn:
            before_batches = conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
            before_vols = conn.execute("SELECT COUNT(*) FROM archive_volumes").fetchone()[0]
            before_sets = conn.execute("SELECT COUNT(*) FROM archive_sets").fetchone()[0]

            for row in rows:
                archive_files_raw = (row.get("archive_files") or "").strip()
                post_date = (row.get("post_date") or "").strip()
                first_msg_id = int(row.get("first_msg_id") or 0)
                last_msg_id = int(row.get("last_msg_id") or 0)
                file_count = int(row.get("file_count") or 0)
                folder_name = (row.get("folder_name") or "").strip()
                caption = (row.get("caption") or "").strip()
                creator_name = (row.get("creator_name") or "").strip()
                all_tags = (row.get("all_tags") or "").strip()
                catalog_caption = (row.get("catalog_caption") or "").strip()

                vol_names = [v.strip() for v in archive_files_raw.split(",") if v.strip()]
                batch_id: int | None = None
                for vol_name in vol_names:
                    b_num = parse_batch_num(vol_name)
                    b_code = f"backup_{b_num:04d}" if b_num is not None else vol_name.split(".")[0]
                    b_id = db.get_or_create_batch(
                        conn,
                        b_num,
                        b_code,
                        source_site="telegram",
                        source_channel_id=settings.source_channel,
                        destination="telegram",
                        created_at=post_date or now,
                    )
                    if batch_id is None:
                        batch_id = b_id
                    db.ensure_volume(
                        conn,
                        b_id,
                        vol_name,
                        backup_channel_id=settings.backup_channel,
                    )

                refcode_code = extract_refcode(f"{caption} {catalog_caption} {folder_name}")
                parent_msg_id, is_comment = extract_parent_info(caption, folder_name)

                if not creator_name or not all_tags:
                    fb_creator_tag, fb_tags = extract_tags_from_caption(caption or catalog_caption)
                    if not creator_name and fb_creator_tag:
                        creator_name = fb_creator_tag
                    if not all_tags and fb_tags:
                        all_tags = fb_tags

                if refcode_code:
                    set_group_key = f"refcode:{refcode_code.lower()}"
                elif parent_msg_id is not None:
                    root_id = _resolve_root_msg_id(parent_msg_id, intervals)
                    set_group_key = f"tg:{settings.source_channel}:{root_id}"
                elif first_msg_id > 0:
                    set_group_key = f"tg:{settings.source_channel}:{first_msg_id}"
                else:
                    set_group_key = f"folder:{folder_name}"

                search_tokens = tokenize_for_fts(
                    creator_name,
                    all_tags,
                    folder_name,
                    caption,
                    catalog_caption,
                    refcode_code,
                    "telegram",
                )

                existing_set = conn.execute(
                    """
                    SELECT id FROM archive_sets
                    WHERE source_site = 'telegram'
                      AND source_channel_id = ?
                      AND first_msg_id = ?
                      AND last_msg_id = ?
                      AND folder_name = ?
                    """,
                    (settings.source_channel, first_msg_id, last_msg_id, folder_name),
                ).fetchone()

                if existing_set:
                    conn.execute(
                        """
                        UPDATE archive_sets SET
                            batch_id = COALESCE(?, batch_id),
                            post_date = ?,
                            file_count = ?,
                            caption = ?,
                            creator_name = ?,
                            all_tags = ?,
                            catalog_caption = ?,
                            refcode_code = ?,
                            set_group_key = ?,
                            parent_msg_id = ?,
                            is_comment = ?,
                            archive_files_raw = ?,
                            search_tokens = ?
                        WHERE id = ?
                        """,
                        (
                            batch_id,
                            post_date,
                            file_count,
                            caption,
                            creator_name,
                            all_tags,
                            catalog_caption,
                            refcode_code,
                            set_group_key,
                            parent_msg_id,
                            1 if is_comment else 0,
                            archive_files_raw,
                            search_tokens,
                            existing_set["id"],
                        ),
                    )
                    report.sets_updated += 1
                else:
                    conn.execute(
                        """
                        INSERT INTO archive_sets(
                            batch_id, source_site, source_channel_id, source_url,
                            post_date, first_msg_id, last_msg_id, file_count,
                            folder_name, caption, creator_name, all_tags,
                            catalog_caption, refcode_code, set_group_key,
                            parent_msg_id, is_comment, local_path,
                            archive_files_raw, search_tokens, created_at
                        ) VALUES (?, 'telegram', ?, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)
                        """,
                        (
                            batch_id,
                            settings.source_channel,
                            post_date,
                            first_msg_id,
                            last_msg_id,
                            file_count,
                            folder_name,
                            caption,
                            creator_name,
                            all_tags,
                            catalog_caption,
                            refcode_code,
                            set_group_key,
                            parent_msg_id,
                            1 if is_comment else 0,
                            archive_files_raw,
                            search_tokens,
                            post_date or now,
                        ),
                    )

            # Sync batch total_files counts
            conn.execute(
                """
                UPDATE batches
                SET total_files = COALESCE(
                    (SELECT SUM(s.file_count) FROM archive_sets s WHERE s.batch_id = batches.id),
                    0
                )
                """
            )

            after_batches = conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
            after_vols = conn.execute("SELECT COUNT(*) FROM archive_volumes").fetchone()[0]
            after_sets = conn.execute("SELECT COUNT(*) FROM archive_sets").fetchone()[0]

            report.batches_created = after_batches - before_batches
            report.volumes_created = after_vols - before_vols
            report.sets_inserted = after_sets - before_sets

    return report


def export_master_index_csv(db: Database, output_path: Path) -> int:
    """Export archive_sets to master_index.csv atomically as a plain-text backup."""
    # Serialize before taking the read snapshot so an older writer cannot
    # publish stale data after a newer one. Linux flock survives CSV replacement
    # because it is held on the containing directory.
    directory = os.open(output_path.parent, os.O_DIRECTORY | os.O_RDONLY)
    tmp_path = None
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        with tempfile.NamedTemporaryFile(
            "w", dir=output_path.parent, prefix=f".{output_path.name}.", suffix=".tmp",
            encoding="utf-8-sig", newline="", delete=False,
        ) as f:
            tmp_path = Path(f.name)
            count = _write_master_index(db, f)
            f.flush()
            os.fsync(f.fileno())
        tmp_path.replace(output_path)
        return count
    finally:
        os.close(directory)
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)


def _write_master_index(db: Database, f: TextIO) -> int:
    with db.connect() as conn:
        conn.execute("BEGIN")
        rows = conn.execute(
            """
            SELECT
                s.archive_files_raw,
                s.batch_id,
                s.post_date,
                s.first_msg_id,
                s.last_msg_id,
                s.file_count,
                s.folder_name,
                s.caption,
                s.creator_name,
                s.all_tags,
                s.catalog_caption
            FROM archive_sets s
            ORDER BY s.id ASC
            """
        ).fetchall()

        vol_by_batch: dict[int, list[str]] = {}
        for vr in conn.execute(
            "SELECT batch_id, volume_name FROM archive_volumes ORDER BY volume_index ASC"
        ).fetchall():
            vol_by_batch.setdefault(vr["batch_id"], []).append(vr["volume_name"])

    writer = csv.DictWriter(f, fieldnames=CSV_FIELDS, extrasaction="ignore")
    writer.writeheader()
    for r in rows:
        archive_files = r["archive_files_raw"]
        if not archive_files and r["batch_id"] in vol_by_batch:
            archive_files = ", ".join(vol_by_batch[r["batch_id"]])
        writer.writerow(
            {
                "archive_files": archive_files,
                "post_date": r["post_date"],
                "first_msg_id": r["first_msg_id"],
                "last_msg_id": r["last_msg_id"],
                "file_count": r["file_count"],
                "folder_name": r["folder_name"],
                "caption": r["caption"],
                "creator_name": r["creator_name"],
                "all_tags": r["all_tags"],
                "catalog_caption": r["catalog_caption"],
            }
        )
    return len(rows)


def main() -> None:
    settings = load_settings()
    crypto = CryptoManager(settings.app_encryption_key)
    db = Database(settings.db_path, crypto=crypto)
    report = run_migration(settings, db)
    stats = db.stats()
    print(
        f"Migration complete: csv_rows={report.csv_rows_read}, "
        f"sets_inserted={report.sets_inserted}, sets_updated={report.sets_updated}, "
        f"batches_created={report.batches_created}, volumes_created={report.volumes_created}, "
        f"parent_cache_inserted={report.parent_cache_inserted}"
    )
    print(f"Database stats: {stats}")


if __name__ == "__main__":
    main()
