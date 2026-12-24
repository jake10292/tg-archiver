"""Second backup channel server-side mirroring, resumable backfill, and download fallback."""

from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable

from telethon.errors import FloodWaitError, MessageIdInvalidError, MessageIdsEmptyError
from telethon.utils import get_peer_id

from app.config import Settings
from app.db import Database
from app.job_control import JobControlError

logger = logging.getLogger(__name__)


@dataclass
class MirrorBackfillReport:
    total: int = 0
    mirrored: int = 0
    skipped: int = 0
    failed: int = 0
    mirror_channel_id: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "total": self.total,
            "mirrored": self.mirrored,
            "skipped": self.skipped,
            "failed": self.failed,
            "mirror_channel_id": self.mirror_channel_id,
        }


def parse_channel_target(raw: str | int | None) -> int | str | None:
    """Normalize a Telegram channel ID (-100...) or @username string."""
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    if re.fullmatch(r"-?\d+", s):
        return int(s)
    return s


def _extract_peer_info(full_or_entity: Any, fallback_target: int | str) -> tuple[int, str, str]:
    title = str(getattr(full_or_entity, "title", None) or "").strip()
    username = str(getattr(full_or_entity, "username", None) or "").strip().lstrip("@")
    try:
        peer_id = int(get_peer_id(full_or_entity))
    except Exception:
        raw_id = getattr(full_or_entity, "id", None)
        if raw_id is not None:
            raw_int = int(raw_id)
            if getattr(full_or_entity, "megagroup", None) is not None or getattr(
                full_or_entity, "broadcast", None
            ) is not None:
                peer_id = raw_int if raw_int < 0 else int(f"-100{raw_int}")
            else:
                peer_id = raw_int
        elif isinstance(fallback_target, int):
            peer_id = fallback_target
        else:
            peer_id = 0
    return peer_id, title, username


async def resolve_mirror_channel(
    client: Any,
    raw_target: str | int,
    *,
    check_post_rights: bool = False,
) -> tuple[Any, int, str, str]:
    """Resolve mirror channel entity, canonical peer ID, title, and username."""
    target = parse_channel_target(raw_target)
    if target is None:
        raise ValueError("Mirror channel ID / @username is not configured.")

    try:
        input_entity = await asyncio.wait_for(client.get_input_entity(target), timeout=25.0)
    except ValueError:
        await asyncio.wait_for(client.get_dialogs(), timeout=25.0)
        input_entity = await asyncio.wait_for(client.get_input_entity(target), timeout=25.0)

    full = input_entity
    if hasattr(client, "get_entity"):
        try:
            full = await asyncio.wait_for(client.get_entity(target), timeout=20.0)
        except Exception:
            full = input_entity

    peer_id, title, username = _extract_peer_info(full, target)

    if check_post_rights:
        if hasattr(full, "broadcast") or hasattr(full, "megagroup"):
            if getattr(full, "left", False):
                raise PermissionError("Your Telegram account is not a member of the mirror channel.")
            is_broadcast = bool(getattr(full, "broadcast", False))
            if is_broadcast and not getattr(full, "creator", False):
                rights = getattr(full, "admin_rights", None)
                if not rights or not getattr(rights, "post_messages", False):
                    raise PermissionError(
                        "Missing permission to post messages in the target broadcast channel."
                    )
        if hasattr(client, "get_permissions"):
            try:
                perms = await asyncio.wait_for(client.get_permissions(full, "me"), timeout=15.0)
                if perms is not None and getattr(perms, "is_banned", False):
                    raise PermissionError("Your account is restricted from posting in this channel.")
            except PermissionError:
                raise
            except Exception:
                pass

    return input_entity, peer_id, title, username


async def test_mirror_channel(
    client: Any,
    raw_target: str | int,
    *,
    primary_backup_channel: int = 0,
) -> dict[str, Any]:
    """Validate that Telethon can resolve the mirror channel and post messages to it."""
    input_entity, peer_id, title, username = await resolve_mirror_channel(
        client, raw_target, check_post_rights=True
    )
    if primary_backup_channel and peer_id == int(primary_backup_channel):
        raise ValueError("Mirror channel cannot be the same as the primary backup channel.")
    label = title or (f"@{username}" if username else str(peer_id))
    return {
        "ok": True,
        "entity": str(type(input_entity).__name__),
        "channel_id": peer_id,
        "title": title,
        "username": username,
        "message": f"Connected to {label} ({peer_id}) — post access verified.",
    }


def _normalize_forward_result(res: Any, expected_len: int) -> list[Any | None]:
    if res is None:
        return [None] * expected_len
    if isinstance(res, list):
        items = list(res)
        if len(items) < expected_len:
            items.extend([None] * (expected_len - len(items)))
        return items[:expected_len]
    return [res] + [None] * max(0, expected_len - 1)


async def forward_messages_drop_author(
    client: Any,
    *,
    from_channel_id: int,
    to_entity: Any,
    msg_ids: list[int],
    check_control: Callable[[], Awaitable[None]] | None = None,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
) -> list[Any | None]:
    """Forward message IDs server-side with `drop_author=True` and polite FloodWait handling."""
    if not msg_ids:
        return []
    for attempt in range(4):
        if check_control:
            await check_control()
        try:
            raw = await asyncio.wait_for(
                client.forward_messages(
                    to_entity,
                    msg_ids,
                    from_peer=from_channel_id,
                    drop_author=True,
                ),
                timeout=45.0,
            )
            return _normalize_forward_result(raw, len(msg_ids))
        except FloodWaitError as fw:
            wait_s = max(1, int(getattr(fw, "seconds", 5))) + 2
            if log_cb:
                await log_cb(f"[Mirror] Telegram FloodWait ({wait_s}s) while forwarding...")
            rem = wait_s
            while rem > 0:
                if check_control:
                    await check_control()
                step = min(2, rem)
                await asyncio.sleep(step)
                rem -= step
        except (MessageIdInvalidError, MessageIdsEmptyError):
            raise
        except (asyncio.CancelledError, JobControlError):
            raise
        except Exception as exc:
            if attempt >= 2:
                raise
            await asyncio.sleep(1.5 * (attempt + 1))
    return [None] * len(msg_ids)


async def auto_mirror_uploaded_volumes(
    client: Any,
    settings: Settings,
    db: Database,
    uploaded_records: list[dict[str, Any]],
    *,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> int:
    """Best-effort server-side forward of newly uploaded .7z volumes to the configured mirror channel."""
    if not uploaded_records:
        return 0

    m_cfg = db.get_mirror_settings(settings)
    if not m_cfg["enabled"] or not m_cfg["channel_id"]:
        return 0

    mirrored_count = 0
    try:
        to_entity, mirror_ch_id, mirror_title, mirror_uname = await resolve_mirror_channel(
            client, m_cfg["channel_id"], check_post_rights=False
        )
        if mirror_ch_id == int(settings.backup_channel):
            if log_cb:
                await log_cb("[Mirror] Skipping auto-mirror: mirror channel matches primary backup channel.")
            return 0

        if not m_cfg.get("resolved_channel_id") or (mirror_title and not m_cfg.get("channel_title")):
            db.save_mirror_settings(
                enabled=bool(m_cfg["enabled"]),
                channel_id=str(m_cfg["channel_id"]),
                resolved_channel_id=mirror_ch_id,
                channel_title=mirror_title or m_cfg.get("channel_title") or "",
            )

        for off in range(0, len(uploaded_records), 20):
            chunk = uploaded_records[off : off + 20]
            msg_ids = [int(r["telegram_msg_id"]) for r in chunk]
            forwarded = await forward_messages_drop_author(
                client,
                from_channel_id=int(settings.backup_channel),
                to_entity=to_entity,
                msg_ids=msg_ids,
                check_control=check_control,
                log_cb=log_cb,
            )
            for rec, fmsg in zip(chunk, forwarded):
                f_id = getattr(fmsg, "id", None) if fmsg is not None else None
                if f_id:
                    db.update_volume_mirror_link(
                        rec["volume_name"],
                        mirror_ch_id,
                        int(f_id),
                        mirror_username=mirror_uname,
                    )
                    rec["mirror_channel_id"] = mirror_ch_id
                    rec["mirror_msg_id"] = int(f_id)
                    mirrored_count += 1

        if log_cb and mirrored_count:
            await log_cb(
                f"[Mirror] Copied {mirrored_count}/{len(uploaded_records)} volume(s) to mirror channel "
                f"{mirror_title or mirror_ch_id} (hide sender)."
            )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("Auto-mirror failed cleanly without failing primary upload: %s", exc)
        if log_cb:
            await log_cb(
                f"[Mirror] Warning: auto-mirror failed ({type(exc).__name__}: {exc}). "
                "Primary upload succeeded; run Mirror Existing Archives later to catch up."
            )
    return mirrored_count


async def run_mirror_backfill(
    client: Any,
    settings: Settings,
    db: Database,
    *,
    chunk_size: int = 15,
    pace_sec: float = 1.0,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
    progress_cb: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> MirrorBackfillReport:
    """Resumable server-side mirror backfill for all uploaded primary archive volumes."""
    m_cfg = db.get_mirror_settings(settings)
    if not m_cfg["channel_id"]:
        raise ValueError("Configure a Mirror Channel ID first before running mirror backfill.")
    if not m_cfg["enabled"]:
        raise ValueError("Enable 'Mirror uploads to second channel' before running mirror backfill.")

    to_entity, mirror_ch_id, mirror_title, mirror_uname = await resolve_mirror_channel(
        client, m_cfg["channel_id"], check_post_rights=True
    )
    if mirror_ch_id == int(settings.backup_channel):
        raise ValueError("Mirror channel cannot be the same as the primary backup channel.")

    db.save_mirror_settings(
        enabled=True,
        channel_id=str(m_cfg["channel_id"]),
        resolved_channel_id=mirror_ch_id,
        channel_title=mirror_title or m_cfg.get("channel_title") or "",
    )

    candidates = db.list_volumes_needing_mirror(target_mirror_channel_id=mirror_ch_id)
    report = MirrorBackfillReport(total=len(candidates), mirror_channel_id=mirror_ch_id)

    async def _emit(stage: str = "mirror_backfill") -> None:
        done = report.mirrored + report.skipped + report.failed
        pct = round((done / report.total) * 100.0, 1) if report.total else 100.0
        if progress_cb:
            await progress_cb({"stage": stage, "percent": pct, **report.to_dict()})

    if not candidates:
        if log_cb:
            await log_cb("[Mirror Backfill] All uploaded volumes are already mirrored to this channel.")
        await _emit("done")
        return report

    if log_cb:
        await log_cb(
            f"[Mirror Backfill] Mirroring {len(candidates)} volume(s) to "
            f"{mirror_title or mirror_ch_id} ({mirror_ch_id}) with hide-sender..."
        )
    await _emit()

    # Preserve batch/volume order cleanly per source backup_channel_id
    eff_chunk = max(1, min(25, int(chunk_size)))
    idx = 0
    while idx < len(candidates):
        if check_control:
            await check_control()

        first_src = int(candidates[idx]["backup_channel_id"])
        chunk: list[dict[str, Any]] = []
        while idx < len(candidates) and len(chunk) < eff_chunk and int(candidates[idx]["backup_channel_id"]) == first_src:
            chunk.append(candidates[idx])
            idx += 1

        msg_ids = [int(r["telegram_msg_id"]) for r in chunk]
        try:
            forwarded = await forward_messages_drop_author(
                client,
                from_channel_id=first_src,
                to_entity=to_entity,
                msg_ids=msg_ids,
                check_control=check_control,
                log_cb=log_cb,
            )
            for row, fmsg in zip(chunk, forwarded):
                f_id = getattr(fmsg, "id", None) if fmsg is not None else None
                if f_id:
                    db.update_volume_mirror_link(
                        row["volume_name"],
                        mirror_ch_id,
                        int(f_id),
                        mirror_username=mirror_uname,
                    )
                    report.mirrored += 1
                else:
                    report.skipped += 1
        except (MessageIdInvalidError, MessageIdsEmptyError):
            # One deleted/missing message inside the batch: isolate 1-by-1 so valid volumes succeed
            for row in chunk:
                if check_control:
                    await check_control()
                try:
                    single = await forward_messages_drop_author(
                        client,
                        from_channel_id=first_src,
                        to_entity=to_entity,
                        msg_ids=[int(row["telegram_msg_id"])],
                        check_control=check_control,
                        log_cb=log_cb,
                    )
                    fmsg = single[0] if single else None
                    f_id = getattr(fmsg, "id", None) if fmsg is not None else None
                    if f_id:
                        db.update_volume_mirror_link(
                            row["volume_name"],
                            mirror_ch_id,
                            int(f_id),
                            mirror_username=mirror_uname,
                        )
                        report.mirrored += 1
                    else:
                        report.skipped += 1
                except (MessageIdInvalidError, MessageIdsEmptyError):
                    report.skipped += 1
                except (asyncio.CancelledError, JobControlError):
                    raise
                except Exception as exc:
                    report.failed += 1
                    if log_cb:
                        await log_cb(f"[Mirror Backfill] Failed on {row['volume_name']}: {exc}")
        except (asyncio.CancelledError, JobControlError):
            raise
        except Exception as exc:
            report.failed += len(chunk)
            if log_cb:
                await log_cb(f"[Mirror Backfill] Chunk error ({len(chunk)} vol): {exc}")

        await _emit()
        if log_cb:
            await log_cb(
                f"[Mirror Backfill] Progress: mirrored {report.mirrored}/{report.total} "
                f"(skipped={report.skipped}, failed={report.failed})"
            )

        if idx < len(candidates) and pace_sec > 0:
            await asyncio.sleep(pace_sec)

    await _emit("done")
    if log_cb:
        await log_cb(
            f"[Mirror Backfill] Done: mirrored {report.mirrored}/{report.total}, "
            f"skipped {report.skipped}, failed {report.failed}."
        )
    return report


async def download_archived_volume_from_telegram(
    client: Any,
    volume: dict[str, Any],
    dest_path: Path,
    *,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
    progress_callback: Callable[[int, int], None] | None = None,
) -> dict[str, Any]:
    """Download an archived .7z volume from primary backup channel, falling back to mirror channel on failure."""
    vol_name = str(volume.get("volume_name") or "volume.7z")
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    async def _try_fetch(ch_id: int, msg_id: int) -> bool:
        dest_path.unlink(missing_ok=True)
        try:
            entity = await asyncio.wait_for(client.get_input_entity(int(ch_id)), timeout=20.0)
        except ValueError:
            await asyncio.wait_for(client.get_dialogs(), timeout=20.0)
            entity = await asyncio.wait_for(client.get_input_entity(int(ch_id)), timeout=20.0)

        msg = await asyncio.wait_for(client.get_messages(entity, ids=int(msg_id)), timeout=25.0)
        if isinstance(msg, list):
            msg = msg[0] if msg else None
        if msg is None or not (
            getattr(msg, "document", None)
            or getattr(msg, "media", None)
            or getattr(msg, "photo", None)
            or getattr(msg, "video", None)
            or getattr(msg, "file", None)
        ):
            return False

        dl_kwargs: dict[str, Any] = {"file": str(dest_path)}
        if progress_callback is not None:
            dl_kwargs["progress_callback"] = progress_callback
        saved = await client.download_media(msg, **dl_kwargs)
        if saved and Path(saved).exists() and Path(saved).stat().st_size > 0:
            if Path(saved) != dest_path:
                Path(saved).replace(dest_path)
            return True
        return dest_path.exists() and dest_path.stat().st_size > 0

    primary_ch = volume.get("backup_channel_id")
    primary_msg = volume.get("telegram_msg_id")
    primary_err: str | None = None

    if primary_ch and primary_msg:
        try:
            if await _try_fetch(int(primary_ch), int(primary_msg)):
                return {
                    "path": dest_path,
                    "source": "primary",
                    "fallback_used": False,
                    "channel_id": int(primary_ch),
                    "msg_id": int(primary_msg),
                }
            primary_err = "Primary message empty or missing media"
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            primary_err = f"{type(exc).__name__}: {exc}"
    else:
        primary_err = "Primary channel/message link not set"

    mirror_ch = volume.get("mirror_channel_id")
    mirror_msg = volume.get("mirror_msg_id")
    if mirror_ch and mirror_msg:
        warn_msg = (
            f"[Mirror Fallback] Primary fetch unavailable for {vol_name} ({primary_err}); "
            f"downloading from mirror channel {mirror_ch} msg {mirror_msg}."
        )
        logger.warning(warn_msg)
        if log_cb:
            await log_cb(warn_msg)
        if await _try_fetch(int(mirror_ch), int(mirror_msg)):
            return {
                "path": dest_path,
                "source": "mirror",
                "fallback_used": True,
                "channel_id": int(mirror_ch),
                "msg_id": int(mirror_msg),
                "primary_error": primary_err,
            }

    raise RuntimeError(
        f"Could not download {vol_name} from primary ({primary_err}) or mirror channel."
    )
