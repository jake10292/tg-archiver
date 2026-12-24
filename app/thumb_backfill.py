"""Resumable fast-path preview thumbnail backfiller for Telegram archive sets (thumbs only, no .7z download)."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable

from telethon.errors import FloodWaitError

from app.config import Settings
from app.db import Database
from app.thumbnails import (
    IMAGE_EXTS,
    VIDEO_EXTS,
    create_webp_thumbnail_from_bytes,
    delete_thumb_dir_for_set,
    delete_thumb_file,
    get_thumbnail_storage_stats,
)


@dataclass
class ThumbBackfillReport:
    total_candidates: int = 0
    scanned: int = 0
    sets_completed: int = 0
    generated: int = 0
    media_extracted: int = 0
    media_skipped_existing: int = 0
    skipped: int = 0
    failed: int = 0
    channels_processed: int = 0
    thumb_count: int = 0
    thumb_bytes: int = 0
    thumb_mb: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        remaining = max(0, self.total_candidates - self.scanned)
        return {
            "total_candidates": self.total_candidates,
            "sets_total": self.total_candidates,
            "scanned": self.scanned,
            "sets_completed": self.sets_completed,
            "sets_remaining": remaining,
            "generated": self.generated,
            "media_extracted": self.media_extracted,
            "media_thumbs_extracted": self.media_extracted,
            "media_skipped_existing": self.media_skipped_existing,
            "skipped": self.skipped,
            "failed": self.failed,
            "channels_processed": self.channels_processed,
            "thumb_count": self.thumb_count,
            "thumb_bytes": self.thumb_bytes,
            "thumb_mb": self.thumb_mb,
        }


def _has_thumb_media(msg: Any) -> bool:
    if msg is None:
        return False
    if getattr(msg, "photo", None) is not None:
        return True
    doc = getattr(msg, "document", None) or getattr(msg, "video", None)
    if doc is not None:
        thumbs = getattr(doc, "thumbs", None)
        # Skip animated vector stickers or documents known to have 0 thumbnails
        if str(getattr(doc, "mime_type", "") or "").lower() == "application/x-tgsticker":
            return False
        if isinstance(thumbs, list) and len(thumbs) == 0:
            return False
        return True
    return False


def _extract_telegram_filename(msg: Any) -> str:
    doc = getattr(msg, "document", None) or getattr(msg, "video", None)
    if doc is not None:
        for attr in getattr(doc, "attributes", None) or []:
            fname = getattr(attr, "file_name", None)
            if fname:
                return str(fname).strip()
    f_obj = getattr(msg, "file", None)
    if f_obj is not None and getattr(f_obj, "name", None):
        return str(f_obj.name).strip()
    return ""


def _classify_telegram_media_type(msg: Any) -> str:
    if getattr(msg, "photo", None) is not None:
        return "image"
    if getattr(msg, "video", None) is not None:
        return "video"
    doc = getattr(msg, "document", None)
    if doc is not None:
        mime = str(getattr(doc, "mime_type", "") or "").lower()
        if mime.startswith("video/"):
            return "video"
        for attr in getattr(doc, "attributes", None) or []:
            if type(attr).__name__ == "DocumentAttributeVideo":
                return "video"
        fname = _extract_telegram_filename(msg)
        if fname:
            ext = Path(fname).suffix.lower()
            if ext in VIDEO_EXTS:
                return "video"
            if ext in IMAGE_EXTS:
                return "image"
    return "image"


def _pick_telegram_thumb_arg(msg: Any) -> Any:
    """Choose an efficient thumbnail size/index without downloading full video or original high-res photo."""
    photo = getattr(msg, "photo", None)
    if photo is not None:
        sizes = getattr(photo, "sizes", None)
        if isinstance(sizes, (list, tuple)) and sizes:
            # Prefer ~320px ('m') or ~800px ('x') PhotoSize objects when available
            by_type = {str(getattr(s, "type", "") or ""): s for s in sizes}
            for pref in ("m", "x"):
                if pref in by_type and type(by_type[pref]).__name__ != "PhotoStrippedSize":
                    return by_type[pref]
            for s in sizes:
                if type(s).__name__ in {"PhotoSize", "PhotoCachedSize"}:
                    return s
        return -1

    doc = getattr(msg, "document", None) or getattr(msg, "video", None)
    if doc is not None:
        thumbs = getattr(doc, "thumbs", None)
        if isinstance(thumbs, (list, tuple)) and thumbs:
            for s in reversed(thumbs):
                if type(s).__name__ != "PhotoStrippedSize":
                    return s
        return -1

    return -1


async def _resolve_discussion_entity(client: Any, entity: Any) -> Any | None:
    """Resolve a channel's linked discussion group entity for comment sets (best-effort)."""
    try:
        from telethon.tl.functions.channels import GetFullChannelRequest
    except Exception:
        return None
    if not callable(client) and not hasattr(client, "__call__"):
        return None
    try:
        full = await asyncio.wait_for(client(GetFullChannelRequest(entity)), timeout=20.0)
        linked_id = getattr(getattr(full, "full_chat", None), "linked_chat_id", None)
        if linked_id:
            try:
                return await asyncio.wait_for(client.get_input_entity(int(linked_id)), timeout=20.0)
            except Exception:
                return int(linked_id)
    except Exception:
        return None
    return None


async def _fetch_messages_chunk(
    client: Any,
    entity: Any,
    msg_ids: list[int],
    *,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> dict[int, Any]:
    if not msg_ids:
        return {}
    for attempt in range(3):
        if check_control:
            await check_control()
        try:
            raw = await asyncio.wait_for(client.get_messages(entity, ids=msg_ids), timeout=30.0)
            if raw is None:
                return {}
            if not isinstance(raw, list):
                raw = [raw]
            return {int(m.id): m for m in raw if m is not None and getattr(m, "id", None)}
        except FloodWaitError as fw:
            wait_s = max(1, int(getattr(fw, "seconds", 5))) + 1
            if log_cb:
                await log_cb(f"[Thumb Backfill] Telegram FloodWait ({wait_s}s) on batch fetch...")
            rem = wait_s
            while rem > 0:
                if check_control:
                    await check_control()
                step = min(2, rem)
                await asyncio.sleep(step)
                rem -= step
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if attempt >= 2:
                if log_cb:
                    await log_cb(f"[Thumb Backfill] Message batch fetch error: {exc}")
                return {}
            await asyncio.sleep(1.5 * (attempt + 1))
    return {}


async def _download_thumb_bytes(
    client: Any,
    msg: Any,
    *,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> bytes:
    thumb_arg = _pick_telegram_thumb_arg(msg)
    for attempt in range(3):
        if check_control:
            await check_control()
        try:
            data = await asyncio.wait_for(
                client.download_media(msg, file=bytes, thumb=thumb_arg),
                timeout=25.0,
            )
            if isinstance(data, (bytes, bytearray)):
                return bytes(data)
            if isinstance(data, (str, Path)):
                p = Path(data)
                if p.exists() and p.is_file():
                    raw = p.read_bytes()
                    p.unlink(missing_ok=True)
                    return raw
            return b""
        except FloodWaitError as fw:
            wait_s = max(1, int(getattr(fw, "seconds", 5))) + 1
            if log_cb:
                await log_cb(f"[Thumb Backfill] Telegram FloodWait ({wait_s}s) downloading thumb...")
            rem = wait_s
            while rem > 0:
                if check_control:
                    await check_control()
                step = min(2, rem)
                await asyncio.sleep(step)
                rem -= step
        except asyncio.CancelledError:
            raise
        except Exception:
            if attempt >= 1:
                return b""
            await asyncio.sleep(1.0)
    return b""


async def backfill_telegram_thumbnails(
    client: Any,
    settings: Settings,
    db: Database,
    *,
    force: bool = False,
    batch_rows: int = 15,
    pace_sec: float = 0.025,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
    progress_cb: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> ThumbBackfillReport:
    """Populate per-media WebP preview thumbnails for Telegram sets using Telegram thumbnails only."""
    candidates = db.list_telegram_sets_missing_thumbnails(force=force)
    report = ThumbBackfillReport(total_candidates=len(candidates))

    def _refresh_disk_stats() -> None:
        disk = get_thumbnail_storage_stats(settings.thumbnails_dir)
        report.thumb_count = int(disk["file_count"])
        report.thumb_bytes = int(disk["total_bytes"])
        report.thumb_mb = float(disk["total_mb"])

    async def _emit(stage: str = "backfill_thumbs") -> None:
        _refresh_disk_stats()
        if progress_cb:
            pct = (
                round((report.scanned / report.total_candidates) * 100.0, 1)
                if report.total_candidates
                else 100.0
            )
            await progress_cb({"stage": stage, "percent": pct, **report.to_dict()})

    _refresh_disk_stats()
    if not candidates:
        if log_cb:
            await log_cb(
                f"[Thumb Backfill] All Telegram sets already upgraded (complete_all). "
                f"Stored previews: {report.thumb_count} ({report.thumb_mb:.2f} MB)."
            )
        await _emit("done")
        return report

    if log_cb:
        await log_cb(
            f"[Thumb Backfill] Found {len(candidates)} Telegram set(s) queued for per-media thumbnails "
            f"(currently {report.thumb_count} file(s), {report.thumb_mb:.2f} MB on disk)."
        )

    by_channel: dict[int, list[dict[str, Any]]] = {}
    for row in candidates:
        ch_id = int(row.get("source_channel_id") or 0)
        by_channel.setdefault(ch_id, []).append(row)

    last_emit_ts = time.monotonic()

    for ch_id, ch_rows in by_channel.items():
        if check_control:
            await check_control()

        if ch_id == 0:
            for row in ch_rows:
                db.update_archive_set_thumbnail(row["id"], thumb_relpath="", thumb_status="skipped")
                report.skipped += 1
                report.scanned += 1
            await _emit()
            continue

        try:
            try:
                entity = await asyncio.wait_for(client.get_input_entity(ch_id), timeout=30.0)
            except ValueError:
                await asyncio.wait_for(client.get_dialogs(), timeout=30.0)
                entity = await asyncio.wait_for(client.get_input_entity(ch_id), timeout=30.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if log_cb:
                await log_cb(
                    f"[Thumb Backfill] Skipping inaccessible channel {ch_id} ({len(ch_rows)} set(s)): {exc}"
                )
            for row in ch_rows:
                db.update_archive_set_thumbnail(row["id"], thumb_relpath="", thumb_status="skipped")
                report.skipped += 1
                report.scanned += 1
            await _emit()
            continue

        report.channels_processed += 1
        discussion_entity: Any | None = None
        if any(bool(r.get("is_comment")) for r in ch_rows):
            discussion_entity = await _resolve_discussion_entity(client, entity)

        if log_cb:
            await log_cb(
                f"[Thumb Backfill] Scanning {len(ch_rows)} set(s) from channel {ch_id}..."
            )

        for i in range(0, len(ch_rows), max(1, batch_rows)):
            chunk = ch_rows[i : i + max(1, batch_rows)]
            if check_control:
                await check_control()

            # Load resume state per set and gather only un-fetched message IDs
            resume_by_set: dict[int, tuple[set[int], int, str]] = {}
            main_missing_ids: set[int] = set()
            cmt_missing_ids: set[int] = set()

            for row in chunk:
                set_id = int(row["id"])
                saved_msg_ids, max_seq, first_rel = db.get_set_thumb_resume_state(set_id)
                resume_by_set[set_id] = (saved_msg_ids, max_seq, first_rel)
                f_id = int(row.get("first_msg_id") or 0)
                l_id = int(row.get("last_msg_id") or 0)
                if f_id <= 0:
                    continue
                end_id = max(f_id, l_id)
                use_disc = bool(row.get("is_comment")) and discussion_entity is not None
                for mid in range(f_id, end_id + 1):
                    if mid in saved_msg_ids:
                        continue
                    if use_disc:
                        cmt_missing_ids.add(mid)
                    else:
                        main_missing_ids.add(mid)

            main_msg_map: dict[int, Any] = {}
            if main_missing_ids:
                sorted_ids = sorted(main_missing_ids)
                for k in range(0, len(sorted_ids), 100):
                    fetched = await _fetch_messages_chunk(
                        client,
                        entity,
                        sorted_ids[k : k + 100],
                        log_cb=log_cb,
                        check_control=check_control,
                    )
                    main_msg_map.update(fetched)

            cmt_msg_map: dict[int, Any] = {}
            if cmt_missing_ids and discussion_entity is not None:
                sorted_cmt = sorted(cmt_missing_ids)
                for k in range(0, len(sorted_cmt), 100):
                    fetched = await _fetch_messages_chunk(
                        client,
                        discussion_entity,
                        sorted_cmt[k : k + 100],
                        log_cb=log_cb,
                        check_control=check_control,
                    )
                    cmt_msg_map.update(fetched)

            for row in chunk:
                if check_control:
                    await check_control()
                set_id = int(row["id"])
                f_id = int(row.get("first_msg_id") or 0)
                l_id = int(row.get("last_msg_id") or 0)
                old_legacy_rel = str(row.get("thumb_relpath") or "").strip()

                if f_id <= 0:
                    db.update_archive_set_thumbnail(set_id, thumb_relpath="", thumb_status="skipped")
                    report.skipped += 1
                    report.scanned += 1
                    continue

                saved_msg_ids, max_seq, first_rel = resume_by_set[set_id]
                seq = max_seq
                end_id = max(f_id, l_id)
                use_disc = bool(row.get("is_comment")) and discussion_entity is not None
                msg_map = cmt_msg_map if use_disc else main_msg_map
                set_dir = settings.thumbnails_dir / f"set_{set_id}"

                for mid in range(f_id, end_id + 1):
                    if check_control:
                        await check_control()
                    if mid in saved_msg_ids:
                        report.media_skipped_existing += 1
                        continue

                    msg = msg_map.get(mid)
                    if not _has_thumb_media(msg):
                        continue

                    raw_thumb = await _download_thumb_bytes(
                        client,
                        msg,
                        log_cb=log_cb,
                        check_control=check_control,
                    )
                    if not raw_thumb:
                        continue

                    seq += 1
                    webp_name = f"{seq:04d}.webp"
                    rel = f"set_{set_id}/{webp_name}"
                    out_path = set_dir / webp_name

                    ok = await asyncio.to_thread(
                        create_webp_thumbnail_from_bytes,
                        raw_thumb,
                        out_path,
                        max_side=settings.thumb_max_side,
                        quality=settings.thumb_webp_quality,
                    )
                    if ok and out_path.exists() and out_path.stat().st_size > 0:
                        media_type = _classify_telegram_media_type(msg)
                        orig_fname = _extract_telegram_filename(msg)
                        sz = int(out_path.stat().st_size)
                        db.add_set_thumb(
                            set_id=set_id,
                            seq_index=seq,
                            relpath=rel,
                            media_type=media_type,
                            source_msg_id=mid,
                            filename=orig_fname,
                            size_bytes=sz,
                        )
                        if not first_rel:
                            first_rel = rel
                        saved_msg_ids.add(mid)
                        report.media_extracted += 1
                    else:
                        seq -= 1
                        out_path.unlink(missing_ok=True)
                        report.failed += 1

                    if pace_sec > 0:
                        await asyncio.sleep(pace_sec)

                    now_m = time.monotonic()
                    if report.media_extracted % 15 == 0 or (now_m - last_emit_ts) >= 3.0:
                        last_emit_ts = now_m
                        await _emit()

                # Finalize set once full range is scanned
                stored_thumbs = db.list_set_thumbs(set_id)
                if stored_thumbs:
                    canonical_first = str(stored_thumbs[0]["relpath"])
                    db.update_archive_set_thumbnail(
                        set_id,
                        thumb_relpath=canonical_first,
                        thumb_status="complete_all",
                    )
                    if old_legacy_rel and not old_legacy_rel.startswith(f"set_{set_id}/"):
                        delete_thumb_file(settings, old_legacy_rel)
                    delete_thumb_file(settings, f"s_{set_id}.webp")
                    report.sets_completed += 1
                    report.generated += 1
                else:
                    delete_thumb_dir_for_set(settings, set_id)
                    if old_legacy_rel:
                        delete_thumb_file(settings, old_legacy_rel)
                    delete_thumb_file(settings, f"s_{set_id}.webp")
                    db.update_archive_set_thumbnail(set_id, thumb_relpath="", thumb_status="skipped")
                    report.skipped += 1

                report.scanned += 1

            await _emit()
            if log_cb:
                rem = max(0, report.total_candidates - report.scanned)
                await log_cb(
                    f"[Thumb Backfill] Sets: {report.scanned}/{report.total_candidates} "
                    f"({rem} remaining, upgraded={report.sets_completed}, skipped={report.skipped}) · "
                    f"Media thumbs extracted={report.media_extracted} "
                    f"(resumed_skipped={report.media_skipped_existing}) · "
                    f"Disk: {report.thumb_count} files ({report.thumb_mb:.2f} MB)"
                )

    await _emit("done")
    if log_cb:
        await log_cb(
            f"[Thumb Backfill] Done: upgraded {report.sets_completed} set(s), skipped {report.skipped}, "
            f"failed {report.failed} · Extracted {report.media_extracted} media preview(s) across "
            f"{report.channels_processed} channel(s) · Disk total: {report.thumb_count} files ({report.thumb_mb:.2f} MB)."
        )
    return report
