"""Shared archival pipeline primitives: disk guard, Discord alerts, 7-Zip packing, upload, and local saving."""

from __future__ import annotations

import asyncio
import inspect
import json
import errno
import os
import re
import secrets
import shutil
import sqlite3
import stat
import subprocess
import time
import urllib.request
import uuid
import weakref
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any, Awaitable, Callable

from telethon.errors import (
    FilePart0MissingError,
    FilePartMissingError,
    FilePartsInvalidError,
    FloodWaitError,
    ServerError,
    TimedOutError,
)

from app.config import Settings
from app.volume_resume import VolumeResume
from app.db import (
    Database,
    extract_reddit_post_id_from_text,
    normalize_reddit_post_id,
    normalize_creator_key,
    resolve_alias_in_map,
    rewrite_tags_with_aliases,
    tokenize_for_fts,
    utc_now_iso,
)
from app.disk_reservations import DiskReservation
from app.job_control import DiskSpaceGuardTriggered
from app.migrate import export_master_index_csv
from app.mirror import auto_mirror_uploaded_volumes
from app.telegram_client import TelegramSessionManager
from app.telegram_fast_dl import FastTelegramUploader
from app.telegram_links import build_telegram_links
from app.thumbnails import (
    delete_thumb_dir_for_set,
    generate_bundle_media_thumbnails,
)

RETRYABLE_ERRORS = (
    ConnectionError,
    TimeoutError,
    asyncio.TimeoutError,
    OSError,
    ServerError,
    TimedOutError,
)
MISSING_PART_ERRORS = (
    FilePart0MissingError,
    FilePartMissingError,
    FilePartsInvalidError,
)

_LOOP_UPLOAD_LOCKS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]" = (
    weakref.WeakKeyDictionary()
)


def get_telegram_upload_lock() -> asyncio.Lock:
    """Return the shared per-event-loop `telegram_upload_lock` guarding Telegram uploads & commits."""
    loop = asyncio.get_running_loop()
    lock = _LOOP_UPLOAD_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _LOOP_UPLOAD_LOCKS[loop] = lock
    return lock


def clean_orphan_temp_dirs(settings: Settings, db: Database) -> int:
    """Delete leftover `job_<id>` staging/archive subdirectories not owned by live/paused/queued jobs."""
    live_ids = db.get_live_job_ids()
    removed = 0
    for root_dir in (settings.staging_dir, settings.archive_dir):
        if not root_dir.exists():
            continue
        for entry in root_dir.iterdir():
            if not entry.is_dir() or not entry.name.startswith("job_"):
                continue
            try:
                jid = int(entry.name[4:])
            except ValueError:
                continue
            if jid not in live_ids:
                shutil.rmtree(entry, ignore_errors=True)
                removed += 1
    return removed


@dataclass
class StagedBundle:
    """Represents one downloaded content folder ready for Telegram packing or local saving."""

    folder_name: str
    staging_path: Path
    source_site: str
    source_channel_id: int = 0
    source_channel_username: str = ""
    source_url: str = ""
    post_date: str = ""
    first_msg_id: int = 0
    last_msg_id: int = 0
    file_count: int = 0
    caption: str = ""
    creator_name: str = ""
    all_tags: str = ""
    catalog_caption: str = ""
    refcode_code: str = ""
    set_group_key: str = ""
    parent_msg_id: int | None = None
    is_comment: bool = False
    checkpoint_id: int = 0
    thumb_relpath: str = ""
    thumb_status: str = ""
    pending_thumbs: list[dict[str, Any]] = field(default_factory=list)
    archived_msg_refs: list[tuple[int, int, int | None, bool]] = field(default_factory=list)
    archived_external_ids: list[str] = field(default_factory=list)
    archived_external_meta: dict[str, dict[str, str]] = field(default_factory=dict)
    needs_ai_normalization: bool = False
    max_thumbs: int | None = None
    bulk_folder: bool = False
    write_info: bool = True


def generate_thumbnails_for_bundles_sync(
    settings: Settings,
    bundles: list[StagedBundle],
    max_thumbs: int | None = None,
    log_notes: list[str] | None = None,
) -> tuple[Path, int, int]:
    """Generate per-media compressed WebP thumbnails for every StagedBundle outside staging_dir (best-effort)."""
    temp_root = settings.thumbnails_dir / f"_pending_{secrets.token_hex(6)}"
    created_count = 0
    skipped_count = 0
    for idx, b in enumerate(bundles):
        if b.pending_thumbs or b.thumb_relpath:
            continue
        bundle_tmp_dir = temp_root / f"b_{idx:04d}"
        eff_max_thumbs = max_thumbs if max_thumbs is not None else b.max_thumbs
        try:
            thumbs, skipped = generate_bundle_media_thumbnails(
                b.staging_path,
                bundle_tmp_dir,
                max_side=settings.thumb_max_side,
                quality=settings.thumb_webp_quality,
                source_site=b.source_site,
                max_thumbs=eff_max_thumbs,
                direct_only=b.bulk_folder,
                log_notes=log_notes,
            )
            skipped_count += skipped
            if thumbs:
                b.pending_thumbs = thumbs
                b.thumb_status = "complete_all"
                created_count += len(thumbs)
            else:
                shutil.rmtree(bundle_tmp_dir, ignore_errors=True)
                b.thumb_status = "skipped"
        except Exception:
            shutil.rmtree(bundle_tmp_dir, ignore_errors=True)
            b.thumb_status = "skipped"
            skipped_count += 1
    return temp_root, created_count, skipped_count


def _commit_bundle_thumbs_conn(
    settings: Settings,
    db: Database,
    conn: Any,
    set_id: int,
    bundle: StagedBundle,
    now: str,
) -> None:
    """Move a bundle's pending thumbnails into `thumbnails/set_<set_id>/` and record `archive_set_thumbs`."""
    if not bundle.pending_thumbs:
        return

    existing_row = conn.execute(
        "SELECT thumb_relpath FROM archive_sets WHERE id = ?", (set_id,)
    ).fetchone()
    old_legacy_rel = str(existing_row["thumb_relpath"] or "") if existing_row else ""

    delete_thumb_dir_for_set(settings, set_id)
    final_dir = settings.thumbnails_dir / f"set_{set_id}"
    final_dir.mkdir(parents=True, exist_ok=True)

    thumb_rows: list[dict[str, Any]] = []
    for t in bundle.pending_thumbs:
        src_path = Path(t["temp_path"])
        if not src_path.exists() or not src_path.is_file():
            continue
        dest_name = str(t["thumb_filename"])
        dest_path = final_dir / dest_name
        shutil.move(str(src_path), str(dest_path))
        thumb_rows.append(
            {
                "seq_index": int(t["seq_index"]),
                "relpath": f"set_{set_id}/{dest_name}",
                "media_type": str(t.get("media_type") or "image"),
                "source_msg_id": t.get("source_msg_id"),
                "filename": str(t.get("filename") or ""),
                "size_bytes": int(dest_path.stat().st_size),
                "created_at": now,
            }
        )

    if thumb_rows:
        db.replace_set_thumbs_conn(
            conn,
            set_id,
            thumb_rows,
            thumb_status="complete_all",
            created_at=now,
        )
        bundle.thumb_relpath = str(thumb_rows[0]["relpath"])
        bundle.thumb_status = "complete_all"
        if old_legacy_rel and not old_legacy_rel.startswith(f"set_{set_id}/"):
            legacy_path = (settings.thumbnails_dir / old_legacy_rel).resolve()
            root = settings.thumbnails_dir.resolve()
            if root in legacy_path.parents and legacy_path.is_file():
                legacy_path.unlink(missing_ok=True)


def find_7zip_exe() -> str:
    for candidate in ("7zz", "7z", "7za"):
        found = shutil.which(candidate)
        if found:
            return found
    raise FileNotFoundError("7-Zip not found. Install it with: sudo dnf install -y 7zip")


def find_unrar_exe() -> str | None:
    """Locate official unrar binary for RAR3/RAR5 archive extraction."""
    for candidate in ("unrar", "/usr/local/bin/unrar", "/usr/bin/unrar"):
        found = shutil.which(candidate) if "/" not in candidate else (candidate if Path(candidate).exists() else None)
        if found:
            return found
    return None


def folder_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def clean_dir(path: Path) -> None:
    shutil.rmtree(path, ignore_errors=True)
    path.mkdir(parents=True, exist_ok=True)


def get_free_disk_gb(path: Path) -> float:
    target = path if path.exists() else path.parent
    usage = shutil.disk_usage(target)
    return usage.free / (1024 ** 3)


def send_discord_alert_sync(webhook_url: str, content: str) -> None:
    """Send a Discord webhook notification (best-effort, non-fatal)."""
    if not webhook_url:
        return
    try:
        payload = json.dumps({"content": content[:1950]}).encode("utf-8")
        req = urllib.request.Request(
            webhook_url,
            data=payload,
            headers={
                "Content-Type": "application/json",
                "User-Agent": "TelegramArchiver/2.0",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            resp.read()
    except Exception:
        pass


async def send_discord_alert(webhook_url: str, content: str) -> None:
    if not webhook_url:
        return
    await asyncio.to_thread(send_discord_alert_sync, webhook_url, content)


def check_disk_guard_or_raise(settings: Settings) -> float:
    """Check free disk space; raise DiskSpaceGuardTriggered if below minimum."""
    free_gb = get_free_disk_gb(settings.base_dir)
    if free_gb < settings.disk_guard_min_free_gb:
        raise DiskSpaceGuardTriggered(free_gb, settings.disk_guard_min_free_gb)
    return free_gb


async def run_with_retry(func: Callable[..., Awaitable[Any]], *args: Any, max_retries: int = 6, **kwargs: Any) -> Any:
    attempt = 0
    while True:
        try:
            return await func(*args, **kwargs)
        except FloodWaitError as exc:
            await asyncio.sleep(exc.seconds + 5)
        except RETRYABLE_ERRORS as exc:
            if isinstance(exc, OSError) and exc.errno == 28:  # ENOSPC
                raise
            attempt += 1
            if attempt > max_retries:
                raise
            backoff = min(60, 5 * (2 ** (attempt - 1)))
            await asyncio.sleep(backoff)


def run_7zip_pack_sync(
    seven_zip_exe: str,
    staging_dir: Path,
    archive_base: Path,
    zip_password: str,
    split_volume_mb: int,
) -> None:
    """Pack `staging_dir` with 7-Zip store mode + AES-256 encrypted headers + split volumes."""
    cmd = [
        seven_zip_exe,
        "a",
        "-t7z",
        "-mx=0",
        f"-p{zip_password}",
        "-mhe=on",
        f"-v{split_volume_mb}m",
        str(archive_base),
        ".",
    ]
    res = subprocess.run(cmd, cwd=str(staging_dir), capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"7-Zip failed:\n{res.stdout}\n{res.stderr}")


async def _terminate_proc_cleanly(proc: asyncio.subprocess.Process) -> None:
    """Terminate a child process cleanly on cancellation or timeout."""
    if proc.returncode is None:
        try:
            proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), timeout=3.0)
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()
        except ProcessLookupError:
            pass


async def _run_subprocess_async(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    timeout_sec: float | None = 1800.0,
) -> tuple[int, str, str]:
    """Run subprocess asynchronously with DEVNULL stdin and guaranteed cancel cleanup."""
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(cwd) if cwd is not None else None,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        coro = proc.communicate()
        stdout_b, stderr_b = await (asyncio.wait_for(coro, timeout=timeout_sec) if timeout_sec else coro)
    except BaseException:
        await _terminate_proc_cleanly(proc)
        raise
    stdout_s = stdout_b.decode("utf-8", errors="replace") if stdout_b else ""
    stderr_s = stderr_b.decode("utf-8", errors="replace") if stderr_b else ""
    return proc.returncode or 0, stdout_s, stderr_s


async def run_7zip_pack_async(
    seven_zip_exe: str,
    staging_dir: Path,
    archive_base: Path,
    zip_password: str,
    split_volume_mb: int,
) -> None:
    """Pack `staging_dir` asynchronously with 7-Zip and kill subprocess cleanly on cancellation."""
    cmd = [
        seven_zip_exe,
        "a",
        "-t7z",
        "-mx=0",
        f"-p{zip_password}",
        "-mhe=on",
        f"-v{split_volume_mb}m",
        str(archive_base),
        ".",
    ]
    code, stdout_s, stderr_s = await _run_subprocess_async(cmd, cwd=staging_dir, timeout_sec=None)
    if code != 0:
        raise RuntimeError(f"7-Zip failed:\n{stdout_s}\n{stderr_s}")


ARCHIVE_UNPACK_EXTS = {".zip", ".rar", ".7z"}
_SPLIT_RAR_PART_RE = re.compile(r"^(?P<stem>.+)\.part(?P<part>\d+)\.rar$", re.IGNORECASE)
_SPLIT_7Z_NUM_RE = re.compile(r"^(?P<stem>.+)\.7z\.(?P<part>\d{3,})$", re.IGNORECASE)
_SPLIT_ZIP_NUM_RE = re.compile(r"^(?P<stem>.+)\.zip\.(?P<part>\d{3,})$", re.IGNORECASE)
_RAR_VOLUME_OLD_RE = re.compile(r"^(?P<stem>.+)\.r(?P<part>\d{2,})$", re.IGNORECASE)
_ZIP_VOLUME_OLD_RE = re.compile(r"^(?P<stem>.+)\.z(?P<part>\d{2,})$", re.IGNORECASE)


@dataclass(frozen=True)
class MultiPartVolumeInfo:
    kind: str  # "rar_part" | "rar_old" | "split_7z" | "split_zip_num" | "zip_old" | "single"
    stem: str
    group_key: str
    part_num: int
    is_primary: bool
    is_continuation_ext: bool = False


def parse_multipart_volume_name(filename: str) -> MultiPartVolumeInfo | None:
    """Classify an archive filename into its multi-part split group, part number, and primary flag."""
    name = (filename or "").strip()
    if not name:
        return None
    m_rar_part = _SPLIT_RAR_PART_RE.match(name)
    if m_rar_part:
        stem = m_rar_part.group("stem")
        part = int(m_rar_part.group("part"))
        return MultiPartVolumeInfo(
            kind="rar_part",
            stem=stem,
            group_key=f"rar_part:{stem.lower()}",
            part_num=part,
            is_primary=(part == 1),
        )
    m_7z = _SPLIT_7Z_NUM_RE.match(name)
    if m_7z:
        stem = m_7z.group("stem")
        part = int(m_7z.group("part"))
        return MultiPartVolumeInfo(
            kind="split_7z",
            stem=stem,
            group_key=f"split_7z:{stem.lower()}",
            part_num=part,
            is_primary=(part == 1),
            is_continuation_ext=(part > 1),
        )
    m_zip_num = _SPLIT_ZIP_NUM_RE.match(name)
    if m_zip_num:
        stem = m_zip_num.group("stem")
        part = int(m_zip_num.group("part"))
        return MultiPartVolumeInfo(
            kind="split_zip_num",
            stem=stem,
            group_key=f"split_zip_num:{stem.lower()}",
            part_num=part,
            is_primary=(part == 1),
            is_continuation_ext=(part > 1),
        )
    low = name.lower()
    if low.endswith(".rar"):
        stem = name[:-4]
        return MultiPartVolumeInfo(
            kind="rar_old",
            stem=stem,
            group_key=f"rar_old:{stem.lower()}",
            part_num=0,
            is_primary=True,
        )
    m_r_old = _RAR_VOLUME_OLD_RE.match(name)
    if m_r_old:
        stem = m_r_old.group("stem")
        part = int(m_r_old.group("part")) + 1
        return MultiPartVolumeInfo(
            kind="rar_old",
            stem=stem,
            group_key=f"rar_old:{stem.lower()}",
            part_num=part,
            is_primary=False,
            is_continuation_ext=True,
        )
    if low.endswith(".zip"):
        stem = name[:-4]
        return MultiPartVolumeInfo(
            kind="zip_old",
            stem=stem,
            group_key=f"zip_old:{stem.lower()}",
            part_num=999_999,
            is_primary=True,
        )
    m_z_old = _ZIP_VOLUME_OLD_RE.match(name)
    if m_z_old:
        stem = m_z_old.group("stem")
        part = int(m_z_old.group("part"))
        return MultiPartVolumeInfo(
            kind="zip_old",
            stem=stem,
            group_key=f"zip_old:{stem.lower()}",
            part_num=part,
            is_primary=False,
            is_continuation_ext=True,
        )
    if low.endswith(".7z"):
        stem = name[:-3]
        return MultiPartVolumeInfo(
            kind="single",
            stem=stem,
            group_key=f"single_7z:{stem.lower()}",
            part_num=1,
            is_primary=True,
        )
    return None


def is_archive_candidate_name(filename: str) -> bool:
    """Return True for supported single or multi-part archive volume filenames."""
    return parse_multipart_volume_name(filename) is not None


def check_multipart_missing_volumes(group_paths: list[Path]) -> str | None:
    """Detect missing sequential split archive parts before invoking extractor."""
    if not group_paths:
        return None
    infos: list[tuple[Path, MultiPartVolumeInfo]] = []
    for p in group_paths:
        mp = parse_multipart_volume_name(p.name)
        if mp is not None:
            infos.append((p, mp))
    if not infos:
        return None

    kind = infos[0][1].kind
    nums = sorted(mp.part_num for _p, mp in infos)
    if kind == "rar_part":
        if nums[0] != 1:
            return "missing archive volume(s) (missing part1.rar) — ensure all parts are downloaded together"
        if len(nums) == 1:
            return "missing archive volume(s) (only part1 found; missing part2+) — ensure all parts are downloaded together"
        missing = [k for k in range(1, nums[-1] + 1) if k not in set(nums)]
        if missing:
            lbl = ", ".join(f"part{k}" for k in missing[:5])
            return f"missing archive volume(s) ({lbl}) — ensure all parts are downloaded together"
        return None

    if kind in {"split_7z", "split_zip_num"}:
        if nums[0] != 1:
            return "missing archive volume(s) (missing .001 first volume) — ensure all parts are downloaded together"
        missing = [k for k in range(1, nums[-1] + 1) if k not in set(nums)]
        if missing:
            lbl = ", ".join(f".{k:03d}" for k in missing[:5])
            return f"missing archive volume(s) ({lbl}) — ensure all parts are downloaded together"
        return None

    if kind == "rar_old":
        has_primary = any(mp.part_num == 0 for _p, mp in infos)
        r_nums = sorted(mp.part_num - 1 for _p, mp in infos if mp.part_num >= 1)
        if r_nums and not has_primary:
            return "missing archive volume(s) (missing .rar head volume) — ensure all parts are downloaded together"
        if r_nums and (r_nums[0] != 0 or set(r_nums) != set(range(0, r_nums[-1] + 1))):
            missing = [f".r{k:02d}" for k in range(0, r_nums[-1] + 1) if k not in set(r_nums)]
            return f"missing archive volume(s) ({', '.join(missing[:5])}) — ensure all parts are downloaded together"
        return None

    if kind == "zip_old":
        has_primary = any(mp.is_primary for _p, mp in infos)
        z_nums = sorted(mp.part_num for _p, mp in infos if not mp.is_primary)
        if z_nums and not has_primary:
            return "missing archive volume(s) (missing .zip head volume) — ensure all parts are downloaded together"
        if z_nums and (z_nums[0] != 1 or set(z_nums) != set(range(1, z_nums[-1] + 1))):
            missing = [f".z{k:02d}" for k in range(1, z_nums[-1] + 1) if k not in set(z_nums)]
            return f"missing archive volume(s) ({', '.join(missing[:5])}) — ensure all parts are downloaded together"
        return None

    return None


def classify_unpack_error(combined_out: str, exit_code: int = 1) -> str:
    """Map unrar / 7z stderr & stdout to a concise, accurate root-cause unpack diagnostic."""
    low = (combined_out or "").lower()
    if any(
        k in low
        for k in (
            "cannot find volume",
            "volumes missing",
            "missing volume",
            "next volume",
            "previous volume",
            "unexpected end of archive",
            "unexpected end of data",
            "no more volumes",
        )
    ):
        return "missing archive volume(s) — ensure all parts are downloaded together"
    if (
        exit_code == 11
        or any(
            k in low
            for k in (
                "incorrect password",
                "wrong password",
                "specified password is incorrect",
                "corrupt file or wrong password",
                "cannot open encrypted archive",
                "enter password",
            )
        )
    ):
        return "wrong or missing password"
    if any(
        k in low
        for k in (
            "unsupported archive format",
            "unsupported method",
            "unsupported feature",
        )
    ):
        return "unsupported archive format"
    if any(
        k in low
        for k in (
            "checksum error",
            "crc failed",
            "data error",
            "headers error",
            "corrupt",
            "is not archive",
            "cannot open the file as",
        )
    ):
        return "corrupt archive or CRC error"
    return f"extraction failed (exit {exit_code})"


def _validate_archive_member_path(raw_name: str) -> str:
    """Validate an archive entry path against zip-slip / traversal attacks."""
    normalized = str(raw_name or "").replace("\\", "/").strip()
    if not normalized:
        return ""
    if normalized.startswith("/") or re.match(r"^[A-Za-z]:", normalized):
        raise ValueError(f"Unsafe absolute archive path: {raw_name!r}")
    parts = [p for p in normalized.split("/") if p not in ("", ".")]
    if any(p == ".." for p in parts):
        raise ValueError(f"Unsafe traversal archive path: {raw_name!r}")
    return "/".join(parts)


def _inspect_zip_archive(archive_path: Path) -> tuple[int, bool]:
    """Validate ZIP member paths, compute uncompressed bytes, and detect encryption."""
    total_bytes = 0
    encrypted = False
    with zipfile.ZipFile(archive_path, "r") as zf:
        for info in zf.infolist():
            rel = _validate_archive_member_path(info.filename)
            mode = (info.external_attr >> 16) & 0o170000
            if stat.S_ISLNK(mode):
                raise ValueError(f"Unsafe symlink in ZIP archive: {rel}")
            if not info.is_dir():
                total_bytes += max(0, int(info.file_size or 0))
            if info.flag_bits & 0x1:
                encrypted = True
    return total_bytes, encrypted


async def _inspect_7z_archive(
    seven_zip_exe: str,
    archive_path: Path,
    password: str,
) -> tuple[int, bool, bool, str]:
    """Inspect 7z/zip/split metadata with 7-Zip. Returns (uncompressed_bytes, encrypted, ok, err_text)."""
    pw_flag = f"-p{password}" if password else "-p-"
    code, stdout_s, stderr_s = await _run_subprocess_async(
        [seven_zip_exe, "l", "-slt", "-y", pw_flag, str(archive_path)],
        timeout_sec=120.0,
    )
    combined = f"{stdout_s}\n{stderr_s}".strip()
    low = combined.lower()
    if code != 0:
        if "wrong password" in low or "encrypted" in low or "headers error" in low:
            return 0, True, False, combined
        return 0, False, False, combined

    sep_idx = stdout_s.find("----------")
    body = stdout_s[sep_idx + 10 :] if sep_idx != -1 else stdout_s
    total_bytes = 0
    encrypted = False
    cur: dict[str, str] = {}

    def _flush_entry(entry: dict[str, str]) -> None:
        nonlocal total_bytes, encrypted
        raw_path = entry.get("Path", "")
        if not raw_path:
            return
        _validate_archive_member_path(raw_path)
        attrs = entry.get("Attributes", "")
        if "Symbolic Link" in entry.get("Characteristics", "") or attrs.startswith("l") or " l" in attrs:
            raise ValueError(f"Unsafe symlink in archive: {raw_path}")
        if entry.get("Encrypted", "").strip() == "+":
            encrypted = True
        if entry.get("Folder", "").strip() != "+":
            try:
                total_bytes += max(0, int(entry.get("Size", "0").strip() or "0"))
            except ValueError:
                pass

    for line in body.splitlines():
        s = line.strip()
        if not s:
            _flush_entry(cur)
            cur = {}
            continue
        if " = " in line:
            k, v = line.split(" = ", 1)
            cur[k.strip()] = v.strip()
    _flush_entry(cur)
    return total_bytes, encrypted, True, ""


async def _inspect_rar_archive(
    unrar_exe: str,
    archive_path: Path,
    password: str,
) -> tuple[int, bool, bool, str, int]:
    """Inspect RAR archive members with unrar. Returns (uncompressed_bytes, encrypted, ok, err_text, exit_code)."""
    pw_flag = f"-p{password}" if password else "-p-"
    code, stdout_s, stderr_s = await _run_subprocess_async(
        [unrar_exe, "lt", "-c-", "-y", pw_flag, str(archive_path)],
        timeout_sec=120.0,
    )
    combined = f"{stderr_s}\n{stdout_s}".strip()
    low = combined.lower()
    if code != 0:
        is_pw = "password" in low or "encrypted" in low or code == 11
        return 0, is_pw, False, combined, code

    total_bytes = 0
    encrypted = False
    cur_name = ""
    cur_type = ""
    cur_size = 0

    def _flush() -> None:
        nonlocal total_bytes, cur_name, cur_type, cur_size
        if cur_name:
            _validate_archive_member_path(cur_name)
            if "symlink" in cur_type or "link" in cur_type:
                raise ValueError(f"Unsafe symlink in RAR archive: {cur_name}")
            if "directory" not in cur_type:
                total_bytes += cur_size
        cur_name = ""
        cur_type = ""
        cur_size = 0

    for line in stdout_s.splitlines():
        stripped = line.strip()
        if not stripped:
            _flush()
            continue
        if ":" not in stripped:
            continue
        k, v = stripped.split(":", 1)
        key = k.strip().lower()
        val = v.strip()
        if key == "name":
            _flush()
            cur_name = val
        elif key == "type":
            cur_type = val.lower()
        elif key == "size":
            try:
                cur_size = max(0, int(val.split()[0]))
            except (ValueError, IndexError):
                cur_size = 0
        elif key == "flags" and "encrypted" in val.lower():
            encrypted = True
    _flush()
    return total_bytes, encrypted, True, "", 0


def _purge_extracted_symlinks(root: Path) -> None:
    """Delete any symlinks created inside extraction dir so nothing escapes staging."""
    for dirpath, dirnames, filenames in os.walk(root, topdown=False, followlinks=False):
        dp = Path(dirpath)
        for fname in filenames:
            p = dp / fname
            if p.is_symlink():
                p.unlink(missing_ok=True)
        for dname in dirnames:
            d = dp / dname
            if d.is_symlink():
                d.unlink(missing_ok=True)


def _move_dir_contents(src_dir: Path, dst_dir: Path) -> tuple[int, str]:
    """Move unpacked top-level entries from `src_dir` into `dst_dir` without colliding."""
    top_entries = sorted(src_dir.iterdir(), key=lambda p: p.name)
    inferred_folder = top_entries[0].name if len(top_entries) == 1 and top_entries[0].is_dir() else ""
    moved_files = 0
    for root, _, files in os.walk(src_dir, followlinks=False):
        moved_files += len([f for f in files if not (Path(root) / f).is_symlink()])

    for entry in top_entries:
        target = dst_dir / entry.name
        if not target.exists():
            shutil.move(str(entry), str(target))
            continue
        if entry.is_dir() and target.is_dir():
            _move_dir_contents(entry, target)
            shutil.rmtree(entry, ignore_errors=True)
        else:
            stem = entry.stem
            suffix = entry.suffix
            idx = 1
            while target.exists():
                target = dst_dir / f"{stem}_{idx}{suffix}"
                idx += 1
            shutil.move(str(entry), str(target))
    return moved_files, inferred_folder


async def _emit_log(log_cb: Callable[[str], Any] | None, msg: str) -> None:
    if not log_cb:
        return
    res = log_cb(msg)
    if inspect.isawaitable(res):
        await res


def _discover_group_volumes(archive_path: Path) -> tuple[Path, list[Path], MultiPartVolumeInfo | None]:
    """Discover primary extraction target and sibling split volumes inside `archive_path.parent`."""
    mp = parse_multipart_volume_name(archive_path.name)
    if mp is None or not archive_path.parent.exists():
        return archive_path, [], mp

    siblings_with_info: list[tuple[Path, MultiPartVolumeInfo]] = []
    for cand in sorted(archive_path.parent.iterdir(), key=lambda p: p.name):
        if not cand.is_file():
            continue
        cmp = parse_multipart_volume_name(cand.name)
        if cmp is not None and cmp.group_key == mp.group_key:
            siblings_with_info.append((cand, cmp))
    if not siblings_with_info:
        return archive_path, [], mp

    primaries = [p for p, info in siblings_with_info if info.is_primary]
    primary = primaries[0] if primaries else sorted(
        siblings_with_info, key=lambda pair: pair[1].part_num
    )[0][0]
    others = [p for p, _info in siblings_with_info if p != primary]
    return primary, others, mp


async def _extract_single_archive_async(
    archive_path: Path,
    *,
    settings: Settings | None,
    passwords: list[str],
    log_cb: Callable[[str], Any] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
    split_siblings: list[Path] | None = None,
) -> tuple[bool, str]:
    """Safely inspect & unpack one single or multi-part archive in place. Returns (extracted, inner_folder)."""
    if check_control:
        await check_control()

    mp = parse_multipart_volume_name(archive_path.name)
    if mp is not None and not mp.is_primary:
        return False, ""

    if split_siblings is None:
        primary, split_siblings, mp = _discover_group_volumes(archive_path)
        if primary != archive_path:
            return False, ""
    else:
        primary = archive_path

    all_group_paths = [primary, *split_siblings]
    missing_reason = check_multipart_missing_volumes(all_group_paths)
    if missing_reason:
        await _emit_log(log_cb, f"[Unpack] Keeping {primary.name} intact ({missing_reason}).")
        return False, ""

    pw_list: list[str] = []
    for pw in passwords:
        p = str(pw or "").strip()
        if p and p not in pw_list:
            pw_list.append(p)
    pw_list.append("")

    is_rar = (mp is not None and mp.kind in {"rar_part", "rar_old"}) or primary.suffix.lower() == ".rar"
    is_split_zip = mp is not None and mp.kind in {"split_zip_num", "zip_old"} and bool(split_siblings or mp.kind == "split_zip_num")
    is_plain_zip = (not is_rar) and (not is_split_zip) and primary.suffix.lower() == ".zip"

    extraction = DiskReservation(settings, get_free_disk_gb) if settings else None
    tmp_extract_dir = primary.parent / f"._unpack_{uuid.uuid4().hex[:10]}"
    try:
        seven_zip = find_7zip_exe()
        unrar_exe = find_unrar_exe()
        if is_rar and not unrar_exe:
            await _emit_log(
                log_cb,
                f"[Unpack] Keeping {primary.name} intact (unsupported archive format / unrar not installed).",
            )
            return False, ""

        chosen_pw: str | None = None
        est_uncompressed = 0
        was_encrypted = False
        inspect_err = ""
        inspect_code = 1

        try:
            if is_plain_zip:
                try:
                    est_uncompressed, was_encrypted = _inspect_zip_archive(primary)
                    chosen_pw = pw_list[0] if was_encrypted else ""
                except (zipfile.BadZipFile, NotImplementedError, RuntimeError):
                    for pw in pw_list:
                        est_uncompressed, enc, ok, ierr = await _inspect_7z_archive(seven_zip, primary, pw)
                        was_encrypted = was_encrypted or enc
                        if ok:
                            chosen_pw = pw
                            break
                        inspect_err = ierr
            elif not is_rar:
                for pw in pw_list:
                    est_uncompressed, enc, ok, ierr = await _inspect_7z_archive(seven_zip, primary, pw)
                    was_encrypted = was_encrypted or enc
                    if ok:
                        chosen_pw = pw
                        break
                    inspect_err = ierr
            else:
                assert unrar_exe is not None
                for pw in pw_list:
                    est_uncompressed, enc, ok, ierr, icode = await _inspect_rar_archive(unrar_exe, primary, pw)
                    was_encrypted = was_encrypted or enc
                    if ok:
                        chosen_pw = pw
                        break
                    inspect_err = ierr
                    inspect_code = icode
        except ValueError as exc:
            await _emit_log(log_cb, f"[Unpack] Rejected unsafe archive {primary.name}: {exc}")
            return False, ""
        except Exception as exc:
            await _emit_log(log_cb, f"[Unpack] Keeping {primary.name} intact ({exc}).")
            return False, ""

        if chosen_pw is None:
            reason = classify_unpack_error(inspect_err, inspect_code)
            if was_encrypted and reason.startswith("extraction failed"):
                reason = "wrong or missing password"
            await _emit_log(log_cb, f"[Unpack] Keeping {primary.name} intact ({reason}).")
            return False, ""

        combined_vol_bytes = sum(
            max(0, int(p.stat().st_size)) for p in all_group_paths if p.exists()
        )
        need_uncompressed = max(est_uncompressed, combined_vol_bytes)
        if settings is not None:
            free_gb = get_free_disk_gb(primary.parent)
            try:
                extraction.resize(need_uncompressed)
            except DiskSpaceGuardTriggered:
                need_gb = need_uncompressed / (1024 ** 3)
                await _emit_log(
                    log_cb,
                    f"[Unpack] Keeping {primary.name} intact (skipped unpack due to low free disk space: "
                    f"needs {need_gb:.2f} GB, free {free_gb:.2f} GB, min {settings.disk_guard_min_free_gb:.1f} GB).",
                )
                return False, ""

        extract_ok = False
        last_err = ""
        last_code = 1
        attempt_pws = [chosen_pw] + [p for p in pw_list if p != chosen_pw] if was_encrypted else [chosen_pw]
        for pw in attempt_pws:
            if check_control:
                await check_control()
            clean_dir(tmp_extract_dir)
            pw_flag = f"-p{pw}" if pw else "-p-"
            if is_rar:
                assert unrar_exe is not None
                cmd = [unrar_exe, "x", "-y", "-o+", "-ol-", pw_flag, str(primary), f"{tmp_extract_dir}/"]
            else:
                cmd = [seven_zip, "x", "-y", pw_flag, f"-o{tmp_extract_dir}", str(primary)]
            code, stdout_s, stderr_s = await _run_subprocess_async(cmd, timeout_sec=1800.0)
            if code == 0:
                extract_ok = True
                break
            last_code = code
            last_err = f"{stderr_s}\n{stdout_s}".strip()
            diag = classify_unpack_error(last_err, code)
            if diag == "wrong or missing password":
                continue
            break

        if not extract_ok:
            reason = classify_unpack_error(last_err, last_code)
            await _emit_log(log_cb, f"[Unpack] Keeping {primary.name} intact ({reason}).")
            return False, ""

        _purge_extracted_symlinks(tmp_extract_dir)
        moved_files, inner_folder = _move_dir_contents(tmp_extract_dir, primary.parent)
        if moved_files == 0 and not inner_folder:
            await _emit_log(log_cb, f"[Unpack] {primary.name} produced no files; keeping archive intact.")
            return False, ""

        primary.unlink(missing_ok=True)
        for sib in split_siblings:
            sib.unlink(missing_ok=True)
        vol_note = f" ({1 + len(split_siblings)} volumes deleted)" if split_siblings else ""
        await _emit_log(
            log_cb,
            f"[Unpack] Extracted {primary.name}{vol_note} ({moved_files} file(s)).",
        )
        return True, inner_folder
    finally:
        if extraction:
            extraction.close()
        shutil.rmtree(tmp_extract_dir, ignore_errors=True)


async def unpack_archives_in_dir_async(
    target_dir: Path,
    *,
    settings: Settings | None = None,
    passwords: list[str] | None = None,
    max_depth: int = 2,
    log_cb: Callable[[str], Any] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> tuple[int, str]:
    """Recursively unpack single or multi-part .zip/.rar/.7z archives under `target_dir` up to `max_depth` passes."""
    if not target_dir.exists():
        return 0, ""

    total_extracted = 0
    inferred_inner_title = ""
    pw_candidates = list(passwords or [])

    for _depth in range(max(1, max_depth)):
        candidates = sorted(
            (
                p
                for p in target_dir.rglob("*")
                if p.is_file()
                and not any(part.startswith("._unpack_") for part in p.parts)
                and (p.suffix.lower() in ARCHIVE_UNPACK_EXTS or is_archive_candidate_name(p.name))
            ),
            key=lambda p: (str(p.parent), p.name.lower()),
        )
        if not candidates:
            break

        grouped: dict[tuple[Path, str], list[tuple[Path, MultiPartVolumeInfo | None]]] = {}
        for p in candidates:
            mp = parse_multipart_volume_name(p.name)
            gkey = mp.group_key if mp is not None else f"raw:{p.name.lower()}"
            grouped.setdefault((p.parent, gkey), []).append((p, mp))

        extracted_this_pass = 0
        for (_parent, _gkey), entries in grouped.items():
            live_entries = [(p, mp) for p, mp in entries if p.exists()]
            if not live_entries:
                continue
            live_entries.sort(
                key=lambda pair: (
                    0 if (pair[1] and pair[1].is_primary) else 1,
                    pair[1].part_num if pair[1] else 0,
                    pair[0].name.lower(),
                )
            )
            primary = live_entries[0][0]
            siblings = [p for p, _mp in live_entries[1:]]
            ok, inner_folder = await _extract_single_archive_async(
                primary,
                settings=settings,
                passwords=pw_candidates,
                log_cb=log_cb,
                check_control=check_control,
                split_siblings=siblings,
            )
            if ok:
                extracted_this_pass += 1
                total_extracted += 1
                if inner_folder and not inferred_inner_title:
                    inferred_inner_title = inner_folder
        if extracted_this_pass == 0:
            break

    return total_extracted, inferred_inner_title


def ensure_bundle_info_txt(bundle: StagedBundle) -> None:
    """Ensure `info.txt` exists inside `bundle.staging_path`."""
    if not bundle.write_info:
        return
    info_path = bundle.staging_path / "info.txt"
    if info_path.exists():
        return
    lines = [
        f"Source Site: {bundle.source_site}",
        f"Date: {bundle.post_date or utc_now_iso()}",
    ]
    if bundle.source_url:
        lines.append(f"Source URL: {bundle.source_url}")
    if bundle.creator_name:
        lines.append(f"Creator: {bundle.creator_name}")
    if bundle.all_tags:
        lines.append(f"Tags: {bundle.all_tags}")
    if bundle.caption:
        lines.append(f"\nCaption:\n{bundle.caption}")
    lines.append("")
    info_path.write_text("\n".join(lines), encoding="utf-8")


async def _reconnect_telegram_client(
    client: Any,
    tg_manager: Any,
    backup_channel: int,
    timeout_sec: float = 30.0,
) -> Any:
    """Reconnect the shared Telegram client cleanly and verify entity cache."""
    if hasattr(tg_manager, "reconnect_active_client"):
        client = await asyncio.wait_for(
            tg_manager.reconnect_active_client(), timeout=timeout_sec + 10.0
        )
    else:
        if hasattr(client, "disconnect"):
            try:
                await asyncio.wait_for(client.disconnect(), timeout=10.0)
            except Exception:
                pass
        if hasattr(client, "connect"):
            await asyncio.wait_for(client.connect(), timeout=timeout_sec)

    try:
        await asyncio.wait_for(client.get_input_entity(backup_channel), timeout=timeout_sec)
    except ValueError:
        await asyncio.wait_for(client.get_dialogs(), timeout=timeout_sec)
        await asyncio.wait_for(client.get_input_entity(backup_channel), timeout=timeout_sec)
    return client


async def _resolve_backup_channel_entity(
    client: Any,
    tg_manager: Any,
    backup_channel: int,
    *,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
    timeout_sec: float = 30.0,
) -> Any:
    """Resolve `backup_channel` with strict timeouts and one reconnect retry."""
    try:
        await asyncio.wait_for(client.get_input_entity(backup_channel), timeout=timeout_sec)
        return client
    except ValueError:
        if log_cb:
            await log_cb(
                f"Channel {backup_channel} not in Telegram entity cache; fetching dialogs..."
            )
        await asyncio.wait_for(client.get_dialogs(), timeout=timeout_sec)
        await asyncio.wait_for(client.get_input_entity(backup_channel), timeout=timeout_sec)
        return client
    except asyncio.TimeoutError:
        if log_cb:
            await log_cb(
                f"Resolving backup channel {backup_channel} timed out after {timeout_sec:.0f}s; reconnecting Telegram client..."
            )
        client = await _reconnect_telegram_client(
            client, tg_manager, backup_channel, timeout_sec=timeout_sec
        )
        return client


async def upload_volume_with_watchdog(
    *,
    client: Any,
    tg_manager: Any,
    backup_channel: int,
    vol: Path,
    batch_num: int,
    vol_index: int,
    vol_total: int,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
    progress_cb: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
    stall_timeout_sec: float = 120.0,
    max_retries: int = 3,
    retry_base_delay_sec: float = 5.0,
    fast_uploader: FastTelegramUploader | None = None,
    fast_upload_connections: int = 4,
    fast_upload_min_mb: float = 10.0,
    caption_override: str | None = None,
    activity_cb: Callable[..., None] | None = None,
) -> tuple[Any, Any]:
    """Upload one volume (`part_size_kb=512`, parallel chunks when >10 MB) with stall watchdog and reconnect retries."""
    size_bytes = vol.stat().st_size
    size_mb = size_bytes / (1024 * 1024)
    caption = caption_override if caption_override is not None else f"Batch #{batch_num:04d} ({vol.name})"
    poll_interval = min(5.0, max(0.02, stall_timeout_sec / 10.0))

    owns_uploader = fast_uploader is None
    active_uploader = fast_uploader or FastTelegramUploader(
        connections_per_file=fast_upload_connections,
        min_file_bytes=int(float(fast_upload_min_mb) * 1024 * 1024),
        log_cb=log_cb,
    )

    retry_count = 0
    flood_count = 0
    need_reconnect = False
    force_standard_upload = False
    uploaded_handle_box: list[Any] = [None]

    if log_cb:
        fast_eligible = active_uploader.is_eligible(client, size_bytes)
        fast_note = (
            f" [{active_uploader.connections_per_file}x parallel 512 KB parts]"
            if fast_eligible
            else ""
        )
        await log_cb(
            f"[Batch #{batch_num:04d}] Uploading {vol.name} ({size_mb:.1f} MB) [{vol_index}/{vol_total}]{fast_note}..."
        )

    try:
      while True:
        t_attempt = time.monotonic()
        last_activity = t_attempt
        last_log_time = t_attempt
        last_log_pct = -5.0
        last_ui_time = 0.0
        latest_snap: dict[str, Any] | None = None

        if progress_cb:
            await progress_cb(
                {
                    "stage": "uploading",
                    "batch_num": batch_num,
                    "volume_name": vol.name,
                    "volume_index": vol_index,
                    "volume_total": vol_total,
                    "percent": 0.0,
                    "mb_per_sec": 0.0,
                    "last_activity": utc_now_iso(),
                }
            )

        def _on_progress(sent: int, total: int) -> None:
            nonlocal last_activity, latest_snap
            now = time.monotonic()
            last_activity = now
            if activity_cb is not None:
                activity_cb(
                    cumulative_key=f"ul:{vol.name}",
                    cumulative_bytes=sent,
                    phase="uploading",
                    file_name=vol.name,
                )
            eff_total = total or size_bytes
            pct = round(min(100.0, (sent / eff_total) * 100), 1) if eff_total else 0.0
            speed = round((sent / (1024 * 1024)) / max(0.1, now - t_attempt), 2)
            latest_snap = {
                "sent": sent,
                "total": eff_total,
                "pct": pct,
                "speed": speed,
                "ts": now,
            }

        async def _flush_progress(force_log: bool = False) -> None:
            nonlocal last_log_time, last_log_pct, last_ui_time
            if latest_snap is None:
                return
            snap = latest_snap
            if progress_cb and (
                force_log
                or (snap["ts"] - last_ui_time) >= 1.0
                or snap["sent"] >= snap["total"]
            ):
                last_ui_time = snap["ts"]
                await progress_cb(
                    {
                        "stage": "uploading",
                        "batch_num": batch_num,
                        "volume_name": vol.name,
                        "volume_index": vol_index,
                        "volume_total": vol_total,
                        "percent": snap["pct"],
                        "mb_per_sec": snap["speed"],
                        "last_activity": utc_now_iso(),
                    }
                )
            if log_cb:
                pct_step = (snap["pct"] - last_log_pct) >= 5.0
                time_step = (snap["ts"] - last_log_time) >= 10.0
                is_done = snap["sent"] >= snap["total"] and snap["pct"] > last_log_pct
                if (pct_step or time_step or is_done or force_log) and (
                    snap["pct"] != last_log_pct or time_step
                ):
                    last_log_pct = snap["pct"]
                    last_log_time = snap["ts"]
                    await log_cb(
                        f"[Batch #{batch_num:04d}] Uploading {vol.name}: {snap['pct']:.1f}% ({snap['speed']:.2f} MB/s)"
                    )

        async def _send_attempt() -> Any:
            nonlocal client, need_reconnect
            if need_reconnect:
                await active_uploader.reset_senders()
                client = await _reconnect_telegram_client(
                    client, tg_manager, backup_channel
                )
                need_reconnect = False
            if uploaded_handle_box[0] is None:
                if force_standard_upload:
                    if hasattr(client, "upload_file"):
                        uploaded_handle_box[0] = await client.upload_file(
                            str(vol),
                            part_size_kb=512,
                            file_size=size_bytes,
                            file_name=vol.name,
                            progress_callback=_on_progress,
                        )
                elif active_uploader.is_eligible(client, size_bytes) or hasattr(client, "upload_file"):
                    uploaded_handle_box[0] = await active_uploader.upload_file(
                        client,
                        vol,
                        file_name=vol.name,
                        progress_callback=_on_progress,
                        check_control=check_control,
                    )
            if uploaded_handle_box[0] is not None:
                return await client.send_file(
                    backup_channel,
                    file=uploaded_handle_box[0],
                    force_document=True,
                    part_size_kb=512,
                    caption=caption,
                )
            return await client.send_file(
                backup_channel,
                file=str(vol),
                force_document=True,
                part_size_kb=512,
                caption=caption,
                progress_callback=_on_progress,
            )

        upload_task = asyncio.create_task(_send_attempt())
        try:
            while not upload_task.done():
                await asyncio.wait({upload_task}, timeout=poll_interval)
                await _flush_progress(force_log=False)
                if check_control:
                    await check_control()
                if (
                    not upload_task.done()
                    and (time.monotonic() - last_activity) > stall_timeout_sec
                ):
                    upload_task.cancel()
                    try:
                        await upload_task
                    except (asyncio.CancelledError, Exception):
                        pass
                    raise asyncio.TimeoutError(
                        f"Upload stalled for {stall_timeout_sec:.0f}s with no activity on {vol.name}"
                    )

            sent_msg = upload_task.result()
            await _flush_progress(force_log=True)
            return sent_msg, client

        except FloodWaitError as exc:
            flood_count += 1
            wait_secs = max(1, int(getattr(exc, "seconds", 0) or 0))
            if activity_cb is not None:
                activity_cb(
                    phase="waiting_flood",
                    file_name=vol.name,
                    expected_wait_sec=float(wait_secs + 2),
                )
            if log_cb:
                await log_cb(
                    f"[Batch #{batch_num:04d}] Telegram FloodWaitError on {vol.name}: waiting {wait_secs}s before retrying..."
                )
            if progress_cb:
                await progress_cb(
                    {
                        "stage": "flood_wait",
                        "batch_num": batch_num,
                        "volume_name": vol.name,
                        "wait_seconds": wait_secs,
                        "last_activity": utc_now_iso(),
                    }
                )
            if flood_count > 10:
                raise
            sleep_rem = float(wait_secs + 2)
            while sleep_rem > 0:
                if check_control:
                    await check_control()
                step = min(2.0, sleep_rem)
                await asyncio.sleep(step)
                sleep_rem -= step

        except (MISSING_PART_ERRORS + RETRYABLE_ERRORS) as exc:
            if isinstance(exc, OSError) and exc.errno == 28:  # ENOSPC
                raise
            is_missing_part = isinstance(exc, MISSING_PART_ERRORS)
            uploaded_handle_box[0] = None
            if is_missing_part:
                force_standard_upload = True
            retry_count += 1
            if retry_count > max_retries:
                if log_cb:
                    await log_cb(
                        f"[Batch #{batch_num:04d}] Upload failed permanently on {vol.name} after {max_retries} retries: {type(exc).__name__}: {exc}"
                    )
                raise
            backoff = min(60.0, retry_base_delay_sec * (2 ** (retry_count - 1)))
            need_reconnect = True
            if log_cb:
                if is_missing_part:
                    await log_cb(
                        f"[Batch #{batch_num:04d}] Telegram reported missing uploaded part (likely part TTL expiration "
                        f"during slow upload or sender mismatch) on {vol.name} ({type(exc).__name__}); "
                        f"retrying volume with a fresh standard upload ({retry_count}/{max_retries}) in {backoff:.1f}s..."
                    )
                else:
                    await log_cb(
                        f"[Batch #{batch_num:04d}] Upload interrupted on {vol.name} ({type(exc).__name__}: {exc}). "
                        f"Reconnecting Telegram client and retrying ({retry_count}/{max_retries}) in {backoff:.1f}s..."
                    )
            sleep_rem = backoff
            while sleep_rem > 0:
                if check_control:
                    await check_control()
                step = min(2.0, sleep_rem)
                await asyncio.sleep(step)
                sleep_rem -= step

        except BaseException:
            if not upload_task.done():
                upload_task.cancel()
                try:
                    await upload_task
                except (asyncio.CancelledError, Exception):
                    pass
            raise
    finally:
      if owns_uploader:
          await active_uploader.close()


async def pack_upload_and_record(
    *,
    job_id: int | None = None,
    settings: Settings,
    db: Database,
    tg_manager: TelegramSessionManager,
    staging_dir: Path,
    archive_dir: Path,
    bundles: list[StagedBundle],
    log_cb: Callable[[str], Awaitable[None]] | None = None,
    progress_cb: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
    client: Any | None = None,
    upload_lock: asyncio.Lock | None = None,
    stall_timeout_sec: float = 120.0,
    max_upload_retries: int = 3,
    retry_base_delay_sec: float = 5.0,
    pre_upload_timeout_sec: float = 30.0,
    max_thumbs: int | None = None,
    activity_cb: Callable[..., None] | None = None,
) -> dict[str, Any]:
    """Pack `staging_dir` into encrypted split .7z, delete staging immediately, upload to Telegram, and record in DB."""
    if not bundles:
        return {"batch_num": None, "volumes": []}

    if check_control:
        await check_control()
    check_disk_guard_or_raise(settings)
    if not settings.zip_password or not settings.backup_channel:
        raise ValueError("Configure ZIP_PASSWORD and BACKUP_CHANNEL before archiving to Telegram.")
    # A restart can occur after SQLite commits but before the worker marks
    # a single-batch bulk job complete. Never resend that batch on Retry.
    bulk_job = job_id and bundles[0].bulk_folder
    if bulk_job:
        with db.connect() as conn:
            receipt = conn.execute("SELECT json_extract(params_json, '$.bulk_receipt') FROM jobs WHERE id=?",
                                   (job_id,)).fetchone()
        if receipt and receipt[0]:
            await asyncio.to_thread(clean_dir, staging_dir)
            await asyncio.to_thread(export_master_index_csv, db, settings.index_csv_path)
            return {"batch_num": receipt[0], "volumes": []}
    seven_zip_exe = find_7zip_exe()

    for b in bundles:
        ensure_bundle_info_txt(b)

    stage_bytes = await asyncio.to_thread(folder_size_bytes, staging_dir)
    resume = None
    previous_batch = None
    pending = settings.archive_dir / "pending_uploads" / f"job_{job_id}" / "progress.enc"
    if job_id and settings.app_encryption_key and (
        stage_bytes >= settings.effective_volume_size_mb * 1024**2 or pending.exists()
    ):
        resume = VolumeResume(settings, job_id)
        identity = [(b.source_site, b.source_channel_id, b.first_msg_id, b.last_msg_id,
                     b.archived_msg_refs, b.archived_external_ids) for b in bundles]
        previous_batch = await asyncio.to_thread(resume.prepare, staging_dir, identity)
        if previous_batch:
            with db.connect() as conn:
                committed = conn.execute("SELECT 1 FROM batches WHERE batch_num=?", (previous_batch,)).fetchone()
            if committed:
                await asyncio.to_thread(clean_dir, staging_dir)
                await asyncio.to_thread(export_master_index_csv, db, settings.index_csv_path)
                resume.clear()
                return {"batch_num": previous_batch, "batch_code": f"backup_{previous_batch:04d}",
                        "volumes": resume.state["records"]}

    # Extract per-media preview thumbnails OUTSIDE staging_dir before packing & wipe
    thumb_notes: list[str] = []
    temp_thumb_root, created_thumbs, skipped_thumbs = await asyncio.to_thread(
        generate_thumbnails_for_bundles_sync,
        settings,
        bundles,
        max_thumbs=max_thumbs,
        log_notes=thumb_notes,
    )
    if log_cb:
        for note in thumb_notes:
            await log_cb(note)
        if created_thumbs or skipped_thumbs:
            await log_cb(
                f"[Thumbnails] Extracted {created_thumbs} per-media preview(s), skipped {skipped_thumbs} before packing."
            )

    batch_num = previous_batch or db.allocate_next_batch_num()
    batch_code = f"backup_{batch_num:04d}"

    archive_dir.mkdir(parents=True, exist_ok=True)
    for old_vol in archive_dir.glob(f"{batch_code}.7z*"):
        old_vol.unlink(missing_ok=True)

    vol_split_mb = settings.effective_volume_size_mb
    archive_base = archive_dir / f"{batch_code}.7z"
    uploaded_records: list[dict[str, Any]] = []
    try:
        if previous_batch:
            await asyncio.to_thread(clean_dir, staging_dir)
            uploaded_records.extend(resume.state["records"])
            volumes = [resume.root / item["name"] for item in resume.state["parts"]]
            if log_cb:
                await log_cb(f"[Batch #{batch_num:04d}] Resuming after {len(uploaded_records)} confirmed volumes.")
        else:
            if log_cb:
                await log_cb(f"[Batch #{batch_num:04d}] Packing with 7-Zip (-mx=0 -mhe=on -v{vol_split_mb}m)...")
            if activity_cb is not None:
                activity_cb(phase="packing_7z", file_name=f"{batch_code}.7z.001")
            if progress_cb:
                await progress_cb({"stage": "packing", "batch_num": batch_num})

            t_pack = time.monotonic()
            # Store mode writes the staged payload again plus encrypted headers.
            packing = DiskReservation(settings, get_free_disk_gb)
            packing.resize(stage_bytes + max(1024**2, stage_bytes // 100))
            pack_task = asyncio.create_task(
                run_7zip_pack_async(
                    seven_zip_exe,
                    staging_dir,
                    archive_base,
                    settings.zip_password,
                    vol_split_mb,
                )
            )
            prev_pack_bytes = 0
            try:
                while not pack_task.done():
                    await asyncio.wait({pack_task}, timeout=1.0)
                    if pack_task.done():
                        break
                    cur_pack_bytes = 0
                    newest_name = f"{batch_code}.7z"
                    newest_mtime = -1.0
                    for vol_cand in archive_dir.glob(f"{batch_code}.7z*"):
                        try:
                            st = vol_cand.stat()
                            cur_pack_bytes += int(st.st_size)
                            if st.st_mtime >= newest_mtime:
                                newest_mtime = st.st_mtime
                                newest_name = vol_cand.name
                        except OSError:
                            pass
                    delta_pack = max(0, cur_pack_bytes - prev_pack_bytes)
                    packing.consume(delta_pack)
                    packing.resize(packing.remaining)
                    prev_pack_bytes = max(prev_pack_bytes, cur_pack_bytes)
                    if activity_cb is not None and delta_pack > 0:
                        activity_cb(
                            delta_bytes=delta_pack,
                            phase="packing_7z",
                            file_name=newest_name,
                        )
                await pack_task
            except BaseException:
                if not pack_task.done():
                    pack_task.cancel()
                    try:
                        await pack_task
                    except (asyncio.CancelledError, Exception):
                        pass
                raise
            finally:
                packing.close()
            # Hard Constraint: delete temp_staging immediately after 7-Zip succeeds, BEFORE Telegram upload begins
            await asyncio.to_thread(clean_dir, staging_dir)

            if log_cb:
                await log_cb(f"[Batch #{batch_num:04d}] Packed in {time.monotonic() - t_pack:.1f}s.")
            volumes = sorted(archive_dir.glob(f"{batch_code}.7z*"))
            if not volumes or any(not v.stat().st_size for v in volumes):
                raise RuntimeError("7-Zip produced no usable volumes")
            if resume:
                # A cancelled thread must finish creating its links before the worker
                # removes the source archive directory.
                preparing = asyncio.create_task(asyncio.to_thread(resume.start, batch_num, volumes))
                try:
                    await asyncio.shield(preparing)
                except asyncio.CancelledError:
                    await preparing
                    raise
        if log_cb:
            vol_names = ", ".join(v.name for v in volumes) or "none"
            await log_cb(
                f"[Batch #{batch_num:04d}] Cleared temp_staging ({len(volumes)} volume(s) ready: {vol_names})."
            )

        batch_fast_uploader = FastTelegramUploader(
            connections_per_file=int(getattr(settings, "tg_fast_upload_connections", 4)),
            min_file_bytes=int(float(getattr(settings, "tg_fast_upload_min_mb", 10.0)) * 1024 * 1024),
            log_cb=log_cb,
        )

        async def _upload_volumes(active_client: Any) -> None:
            if log_cb:
                await log_cb(
                    f"[Batch #{batch_num:04d}] Resolving backup channel {settings.backup_channel} before upload..."
                )
            active_client = await _resolve_backup_channel_entity(
                active_client,
                tg_manager,
                settings.backup_channel,
                log_cb=log_cb,
                timeout_sec=pre_upload_timeout_sec,
            )
            if log_cb:
                await log_cb(
                    f"[Batch #{batch_num:04d}] Backup channel resolved. Starting upload loop for {len(volumes)} volume(s)..."
                )

            try:
              for idx, vol in enumerate(volumes, start=1):
                if idx <= len(uploaded_records):
                    continue
                size_bytes = vol.stat().st_size
                if log_cb:
                    await log_cb(
                        f"[Batch #{batch_num:04d}] Starting upload_volume_with_watchdog for {vol.name} "
                        f"({size_bytes / (1024 * 1024):.1f} MB)..."
                    )
                sent_msg, active_client = await upload_volume_with_watchdog(
                    client=active_client,
                    tg_manager=tg_manager,
                    backup_channel=settings.backup_channel,
                    vol=vol,
                    batch_num=batch_num,
                    vol_index=idx,
                    vol_total=len(volumes),
                    log_cb=log_cb,
                    progress_cb=progress_cb,
                    check_control=check_control,
                    stall_timeout_sec=stall_timeout_sec,
                    max_retries=max_upload_retries,
                    retry_base_delay_sec=retry_base_delay_sec,
                    fast_uploader=batch_fast_uploader,
                    fast_upload_connections=int(getattr(settings, "tg_fast_upload_connections", 4)),
                    fast_upload_min_mb=float(getattr(settings, "tg_fast_upload_min_mb", 10.0)),
                    activity_cb=activity_cb,
                )
                web_link, tg_link = build_telegram_links(settings.backup_channel, sent_msg.id)
                uploaded_records.append(
                    {
                        "volume_name": vol.name,
                        "volume_index": idx,
                        "size_bytes": size_bytes,
                        "telegram_msg_id": sent_msg.id,
                        "web_link": web_link,
                        "tg_link": tg_link,
                    }
                )
                if resume:
                    resume.confirm(uploaded_records[-1])
                if progress_cb:
                    await progress_cb(
                        {
                            "stage": "uploaded_volume",
                            "batch_num": batch_num,
                            "volume_name": vol.name,
                            "volume_index": idx,
                            "volume_total": len(volumes),
                            "percent": 100.0,
                            "latest_link": web_link,
                            "tg_link": tg_link,
                        }
                    )
                if log_cb:
                    await log_cb(f"[Batch #{batch_num:04d}] Uploaded {vol.name} -> {web_link}")
                if idx < len(volumes):
                    await asyncio.sleep(1.5)
            finally:
              await batch_fast_uploader.close()

        active_upload_lock = upload_lock if upload_lock is not None else get_telegram_upload_lock()
        if active_upload_lock.locked() and log_cb:
            await log_cb("[Queue] Waiting for active Telegram upload slot...")

        async with active_upload_lock:
            if check_control:
                await check_control()

            if client is not None:
                if log_cb:
                    await log_cb(
                        f"[Batch #{batch_num:04d}] Using active Telegram client session for upload (no lock re-entry)."
                    )
                await _upload_volumes(client)
            else:
                if log_cb:
                    await log_cb(f"[Batch #{batch_num:04d}] Acquiring Telegram session lock for upload...")
                async with tg_manager.acquire() as acquired_client:
                    if log_cb:
                        await log_cb(
                            f"[Batch #{batch_num:04d}] Acquired Telegram session lock and client for upload."
                        )
                    await _upload_volumes(acquired_client)

            # Persist batch, volumes, and archive_sets in SQLite + auto-export master_index.csv
            archive_files_raw = ", ".join(r["volume_name"] for r in uploaded_records)
            now = utc_now_iso()
            with db.connect() as conn:
                b_id = db.get_or_create_batch(
                    conn,
                    batch_num,
                    batch_code,
                    source_site=bundles[0].source_site,
                    source_channel_id=bundles[0].source_channel_id or None,
                    destination="telegram",
                    created_at=now,
                )
                for rec in uploaded_records:
                    conn.execute(
                        """
                        INSERT INTO archive_volumes(
                            batch_id, volume_name, volume_index, size_bytes,
                            backup_channel_id, telegram_msg_id, web_link, tg_link, uploaded_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(volume_name) DO UPDATE SET
                            batch_id = excluded.batch_id,
                            size_bytes = excluded.size_bytes,
                            backup_channel_id = excluded.backup_channel_id,
                            telegram_msg_id = excluded.telegram_msg_id,
                            web_link = excluded.web_link,
                            tg_link = excluded.tg_link,
                            uploaded_at = excluded.uploaded_at,
                            mirror_channel_id = CASE WHEN archive_volumes.telegram_msg_id IS NOT excluded.telegram_msg_id THEN NULL ELSE archive_volumes.mirror_channel_id END,
                            mirror_msg_id = CASE WHEN archive_volumes.telegram_msg_id IS NOT excluded.telegram_msg_id THEN NULL ELSE archive_volumes.mirror_msg_id END,
                            mirror_web_link = CASE WHEN archive_volumes.telegram_msg_id IS NOT excluded.telegram_msg_id THEN '' ELSE archive_volumes.mirror_web_link END,
                            mirror_tg_link = CASE WHEN archive_volumes.telegram_msg_id IS NOT excluded.telegram_msg_id THEN '' ELSE archive_volumes.mirror_tg_link END,
                            mirrored_at = CASE WHEN archive_volumes.telegram_msg_id IS NOT excluded.telegram_msg_id THEN NULL ELSE archive_volumes.mirrored_at END
                        """,
                        (
                            b_id,
                            rec["volume_name"],
                            rec["volume_index"],
                            rec["size_bytes"],
                            settings.backup_channel,
                            rec["telegram_msg_id"],
                            rec["web_link"],
                            rec["tg_link"],
                            now,
                        ),
                    )
                _insert_archive_sets(conn, b_id, bundles, archive_files_raw, now, settings=settings, db=db)
                if bulk_job:
                    conn.execute("UPDATE jobs SET params_json=json_set(params_json, '$.bulk_receipt', ?) WHERE id=?",
                                 (batch_num, job_id))
                conn.execute(
                    "UPDATE batches SET total_files = COALESCE((SELECT SUM(file_count) FROM archive_sets WHERE batch_id = ?), 0), total_bytes = ? WHERE id = ?",
                    (b_id, sum(r["size_bytes"] for r in uploaded_records), b_id),
                )

            shutil.rmtree(temp_thumb_root, ignore_errors=True)
            await asyncio.to_thread(export_master_index_csv, db, settings.index_csv_path)
            if resume:
                resume.clear()
            await asyncio.to_thread(clean_dir, archive_dir)

            # Best-effort server-side copy to second backup mirror channel (never fails primary upload)
            m_cfg = db.get_mirror_settings(settings)
            if m_cfg["enabled"] and m_cfg["channel_id"] and uploaded_records:
                if client is not None:
                    await auto_mirror_uploaded_volumes(
                        client,
                        settings,
                        db,
                        uploaded_records,
                        log_cb=log_cb,
                        check_control=check_control,
                    )
                else:
                    try:
                        async with tg_manager.acquire() as mirror_client:
                            await auto_mirror_uploaded_volumes(
                                mirror_client,
                                settings,
                                db,
                                uploaded_records,
                                log_cb=log_cb,
                                check_control=check_control,
                            )
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        if log_cb:
                            await log_cb(
                                f"[Mirror] Warning: could not acquire Telegram client for auto-mirror ({exc}). "
                                "Primary upload succeeded; run Mirror Existing Archives later."
                            )
    except BaseException:
        shutil.rmtree(temp_thumb_root, ignore_errors=True)
        raise

    return {
        "batch_num": batch_num,
        "batch_code": batch_code,
        "volumes": uploaded_records,
    }


def reserve_bundle_dir(parent: Path, name: str) -> Path:
    """Reserve a new directory even if another job chose the same display name."""
    if not name or name in {".", ".."} or Path(name).name != name:
        raise ValueError("Expected a single bundle folder name")
    parent.mkdir(parents=True, exist_ok=True)
    number = 1
    while True:
        candidate = parent / (name if number == 1 else f"{name} ({number})")
        try:
            candidate.mkdir()
            return candidate
        except FileExistsError:
            number += 1


def save_local_bundles(
    *,
    settings: Settings,
    db: Database,
    bundles: list[StagedBundle],
    max_thumbs: int | None = None,
    log_notes: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Move staged bundles into `local_downloads/<site_key>/<folder_name>` and index them in SQLite."""
    if not bundles:
        return []

    local_root = settings.base_dir / "local_downloads"
    local_root.mkdir(parents=True, exist_ok=True)
    now = utc_now_iso()
    saved: list[dict[str, Any]] = []

    temp_thumb_root, _created, _skipped = generate_thumbnails_for_bundles_sync(
        settings,
        bundles,
        max_thumbs=max_thumbs,
        log_notes=log_notes,
    )
    try:
        with db.connect() as conn:
            for b in bundles:
                ensure_bundle_info_txt(b)
                dest_dir = reserve_bundle_dir(local_root / b.source_site, b.folder_name)
                try:
                    b.staging_path.rename(dest_dir)  # Replace only our empty reservation.
                except OSError as exc:
                    if exc.errno != errno.EXDEV:
                        raise
                    shutil.copytree(b.staging_path, dest_dir, dirs_exist_ok=True)
                    shutil.rmtree(b.staging_path)
                b.folder_name = dest_dir.name

                set_id = _upsert_archive_set_row(
                    conn,
                    batch_id=None,
                    bundle=b,
                    local_path=str(dest_dir),
                    archive_files_raw="",
                    now=now,
                )
                _commit_bundle_thumbs_conn(settings, db, conn, set_id, b, now)
                _record_bundle_msg_refs_conn(db, conn, None, b, now)
                saved.append({"folder_name": b.folder_name, "local_path": str(dest_dir), "file_count": b.file_count})
    finally:
        shutil.rmtree(temp_thumb_root, ignore_errors=True)

    export_master_index_csv(db, settings.index_csv_path)
    return saved


def _upsert_archive_set_row(
    conn: Any,
    *,
    batch_id: int | None,
    bundle: StagedBundle,
    local_path: str,
    archive_files_raw: str,
    now: str,
) -> int:
    b = bundle
    if b.set_group_key:
        group_key = b.set_group_key
    elif batch_id is None:
        group_key = f"local:{b.source_site}:{b.folder_name}"
    elif b.source_site != "telegram" and not b.refcode_code:
        group_key = f"{b.source_site}:batch:{batch_id}:{b.folder_name}"
    elif b.refcode_code:
        group_key = f"refcode:{b.refcode_code.lower()}"
    else:
        group_key = f"{b.source_site}:{b.source_channel_id}:{b.first_msg_id or b.folder_name}"

    alias_map = Database._load_creator_alias_map_conn(conn)
    eff_creator = b.creator_name
    creator_tag_key = normalize_creator_key(eff_creator)
    if alias_map and creator_tag_key and creator_tag_key in alias_map:
        eff_creator = resolve_alias_in_map(eff_creator, alias_map)
    eff_tags = b.all_tags
    if alias_map and (eff_tags or (creator_tag_key and creator_tag_key in alias_map)):
        eff_tags = rewrite_tags_with_aliases(
            eff_tags,
            alias_map,
            canonical_creator=eff_creator if (creator_tag_key and creator_tag_key in alias_map) else "",
        )

    tokens = tokenize_for_fts(
        eff_creator,
        eff_tags,
        b.folder_name,
        b.caption,
        b.catalog_caption,
        b.refcode_code,
        b.source_site,
    )
    src_uname = b.source_channel_username.strip().lstrip("@")
    eff_status = b.thumb_status or ("complete_all" if b.pending_thumbs else ("ok" if b.thumb_relpath else "skipped"))
    cursor = conn.execute(
        """
        INSERT INTO archive_sets(
            batch_id, source_site, source_channel_id, source_channel_username, source_url,
            post_date, first_msg_id, last_msg_id, file_count,
            folder_name, caption, creator_name, all_tags,
            catalog_caption, refcode_code, set_group_key,
            parent_msg_id, is_comment, local_path,
            archive_files_raw, search_tokens, thumb_relpath, thumb_status, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(source_site, source_channel_id, first_msg_id, last_msg_id, folder_name)
        WHERE source_site = 'telegram' DO UPDATE SET
            batch_id = COALESCE(excluded.batch_id, archive_sets.batch_id),
            source_channel_username = CASE WHEN excluded.source_channel_username != '' THEN excluded.source_channel_username ELSE archive_sets.source_channel_username END,
            source_url = CASE WHEN excluded.source_url != '' THEN excluded.source_url ELSE archive_sets.source_url END,
            file_count = excluded.file_count,
            caption = excluded.caption,
            creator_name = excluded.creator_name,
            all_tags = excluded.all_tags,
            catalog_caption = excluded.catalog_caption,
            refcode_code = excluded.refcode_code,
            set_group_key = excluded.set_group_key,
            local_path = CASE WHEN excluded.local_path != '' THEN excluded.local_path ELSE archive_sets.local_path END,
            archive_files_raw = CASE WHEN excluded.archive_files_raw != '' THEN excluded.archive_files_raw ELSE archive_sets.archive_files_raw END,
            search_tokens = excluded.search_tokens,
            thumb_relpath = CASE WHEN excluded.thumb_relpath != '' THEN excluded.thumb_relpath ELSE archive_sets.thumb_relpath END,
            thumb_status = CASE WHEN excluded.thumb_relpath != '' THEN excluded.thumb_status ELSE CASE WHEN archive_sets.thumb_relpath != '' THEN archive_sets.thumb_status ELSE excluded.thumb_status END END
        """,
        (
            batch_id,
            b.source_site,
            b.source_channel_id,
            src_uname,
            b.source_url,
            b.post_date or now[:19].replace("T", " "),
            b.first_msg_id,
            b.last_msg_id,
            b.file_count,
            b.folder_name,
            b.caption,
            eff_creator,
            eff_tags,
            b.catalog_caption,
            b.refcode_code,
            group_key,
            b.parent_msg_id,
            1 if b.is_comment else 0,
            local_path,
            archive_files_raw,
            tokens,
            b.thumb_relpath,
            eff_status,
            now,
        ),
    )
    if b.source_site != "telegram":
        return int(cursor.lastrowid)
    row = conn.execute(
        """
        SELECT id FROM archive_sets
        WHERE source_site = ? AND source_channel_id = ?
          AND first_msg_id = ? AND last_msg_id = ? AND folder_name = ?
        """,
        (b.source_site, b.source_channel_id, b.first_msg_id, b.last_msg_id, b.folder_name),
    ).fetchone()
    return int(row["id"])


def _record_bundle_msg_refs_conn(
    db: Database,
    conn: Any,
    batch_id: int | None,
    bundle: StagedBundle,
    now: str,
) -> None:
    if bundle.source_site == "reddit":
        rd_ids: set[str] = {
            normalize_reddit_post_id(str(p or ""))
            for p in (bundle.archived_external_ids or ())
            if normalize_reddit_post_id(str(p or ""))
        }
        for t in bundle.pending_thumbs or ():
            pid = extract_reddit_post_id_from_text(str(t.get("filename") or ""))
            if pid:
                rd_ids.add(pid)
        if rd_ids:
            db.record_reddit_archived(
                rd_ids,
                target_key=bundle.set_group_key,
                post_meta=bundle.archived_external_meta,
                batch_id=batch_id,
                source_url=bundle.source_url,
                conn=conn,
                now=now,
            )
        return
    if bundle.source_site != "telegram":
        return
    refs: list[tuple[int, int, int, int | None, int | None, str]] = []
    if bundle.archived_msg_refs:
        for chat_id, msg_id, parent_id, _is_cmt in bundle.archived_msg_refs:
            refs.append(
                (
                    int(chat_id),
                    int(msg_id),
                    int(bundle.source_channel_id),
                    parent_id,
                    batch_id,
                    bundle.folder_name,
                )
            )
    elif bundle.source_channel_id and bundle.first_msg_id > 0 and not bundle.is_comment:
        end_id = max(bundle.first_msg_id, bundle.last_msg_id)
        if (end_id - bundle.first_msg_id) <= 1000:
            for mid in range(bundle.first_msg_id, end_id + 1):
                refs.append(
                    (
                        int(bundle.source_channel_id),
                        mid,
                        int(bundle.source_channel_id),
                        bundle.parent_msg_id,
                        batch_id,
                        bundle.folder_name,
                    )
                )
    if refs:
        db.record_archived_telegram_messages_conn(conn, refs, now=now)


def _insert_archive_sets(
    conn: Any,
    batch_id: int,
    bundles: list[StagedBundle],
    archive_files_raw: str,
    now: str,
    *,
    settings: Settings | None = None,
    db: Database | None = None,
) -> None:
    for b in bundles:
        set_id = _upsert_archive_set_row(
            conn,
            batch_id=batch_id,
            bundle=b,
            local_path="",
            archive_files_raw=archive_files_raw,
            now=now,
        )
        if settings is not None and db is not None:
            _commit_bundle_thumbs_conn(settings, db, conn, set_id, b, now)
        if db is not None:
            _record_bundle_msg_refs_conn(db, conn, batch_id, b, now)


def _measure_path_stats(path: Path) -> tuple[int, int]:
    """Return `(file_count, total_bytes)` under `path`, tolerating concurrent deletions."""
    if not path.exists():
        return 0, 0
    if path.is_file():
        try:
            return 1, int(path.stat().st_size)
        except OSError:
            return 0, 0
    count = 0
    total = 0
    try:
        for root, _dirs, files in os.walk(path):
            for fname in files:
                fpath = Path(root) / fname
                try:
                    total += int(fpath.stat().st_size)
                    count += 1
                except OSError:
                    continue
    except OSError:
        pass
    return count, total


def inspect_storage_health(settings: Settings, db: Database) -> dict[str, Any]:
    """Return read-only disk, SQLite, thumbnail, hosted media, and temp/orphan breakdown."""
    target = settings.base_dir if settings.base_dir.exists() else settings.base_dir.parent
    usage = shutil.disk_usage(target)
    gb = 1024 ** 3
    free_gb = round(usage.free / gb, 2)
    disk = {
        "total_gb": round(usage.total / gb, 2),
        "used_gb": round(usage.used / gb, 2),
        "free_gb": free_gb,
        "used_pct": round((usage.used / usage.total) * 100, 1) if usage.total else 0.0,
        "guard_min_free_gb": settings.disk_guard_min_free_gb,
        "disk_ok": free_gb >= settings.disk_guard_min_free_gb,
    }
    db_file = Path(settings.db_path)
    wal_file = Path(f"{settings.db_path}-wal")
    shm_file = Path(f"{settings.db_path}-shm")

    db_info: dict[str, Any] = {
        "db_path": str(db_file),
        "db_bytes": int(db_file.stat().st_size) if db_file.exists() else 0,
        "wal_bytes": int(wal_file.stat().st_size) if wal_file.exists() else 0,
        "shm_bytes": int(shm_file.stat().st_size) if shm_file.exists() else 0,
    }
    try:
        with db.connect() as conn:
            db_info["journal_mode"] = str(conn.execute("PRAGMA journal_mode;").fetchone()[0])
            db_info["synchronous"] = int(conn.execute("PRAGMA synchronous;").fetchone()[0])
            db_info["busy_timeout"] = int(conn.execute("PRAGMA busy_timeout;").fetchone()[0])
            db_info["page_size"] = int(conn.execute("PRAGMA page_size;").fetchone()[0])
            db_info["page_count"] = int(conn.execute("PRAGMA page_count;").fetchone()[0])
            db_info["freelist_count"] = int(conn.execute("PRAGMA freelist_count;").fetchone()[0])
            live_rows = conn.execute(
                "SELECT id, site_key, status FROM jobs WHERE status IN ('running', 'queued', 'paused', 'paused_for_restart') ORDER BY id ASC"
            ).fetchall()
            live_jobs = [dict(r) for r in live_rows]
    except Exception:
        live_jobs = []

    live_ids = {int(j["id"]) for j in live_jobs}
    thumbs_count, thumbs_bytes = _measure_path_stats(settings.thumbnails_dir)
    hosted_count, hosted_bytes = _measure_path_stats(settings.hosted_media_dir)

    orphan_dirs: list[dict[str, Any]] = []
    live_temp_dirs: list[dict[str, Any]] = []
    other_temp_dirs: list[dict[str, Any]] = []
    staging_total = 0
    archives_total = 0

    for label, root_dir in (("staging", settings.staging_dir), ("archives", settings.archive_dir)):
        if not root_dir.exists():
            continue
        root_bytes = 0
        for entry in sorted(root_dir.iterdir(), key=lambda p: p.name):
            if not entry.is_dir():
                try:
                    root_bytes += int(entry.stat().st_size)
                except OSError:
                    pass
                continue
            fcnt, fbytes = _measure_path_stats(entry)
            root_bytes += fbytes
            info: dict[str, Any] = {
                "location": label,
                "name": entry.name,
                "path": str(entry),
                "file_count": fcnt,
                "size_bytes": fbytes,
            }
            if entry.name.startswith("job_"):
                try:
                    jid = int(entry.name[4:])
                except ValueError:
                    other_temp_dirs.append(info)
                    continue
                info["job_id"] = jid
                if jid in live_ids:
                    live_temp_dirs.append(info)
                else:
                    orphan_dirs.append(info)
            else:
                other_temp_dirs.append(info)
        if label == "staging":
            staging_total = root_bytes
        else:
            archives_total = root_bytes

    orphan_bytes = sum(int(d["size_bytes"]) for d in orphan_dirs)
    return {
        "disk": disk,
        "database": db_info,
        "thumbnails": {
            "path": str(settings.thumbnails_dir),
            "file_count": thumbs_count,
            "size_bytes": thumbs_bytes,
        },
        "hosted_media": {
            "path": str(settings.hosted_media_dir),
            "file_count": hosted_count,
            "size_bytes": hosted_bytes,
        },
        "temp": {
            "staging_bytes": staging_total,
            "archives_bytes": archives_total,
            "live_jobs": live_jobs,
            "live_temp_dirs": live_temp_dirs,
            "orphan_dirs": orphan_dirs,
            "orphan_count": len(orphan_dirs),
            "orphan_bytes": orphan_bytes,
            "other_temp_dirs": other_temp_dirs,
        },
    }


def cleanup_orphan_temp_dirs_detailed(settings: Settings, db: Database) -> dict[str, Any]:
    """Safely delete ONLY orphaned `job_<id>` staging/archive dirs and run `PRAGMA optimize`."""
    removed_dirs: list[dict[str, Any]] = []
    reclaimed_bytes = 0
    for label, root_dir in (("staging", settings.staging_dir), ("archives", settings.archive_dir)):
        if not root_dir.exists():
            continue
        for entry in sorted(root_dir.iterdir(), key=lambda p: p.name):
            if not entry.is_dir() or not entry.name.startswith("job_"):
                continue
            try:
                jid = int(entry.name[4:])
            except ValueError:
                continue
            # Re-read live job IDs immediately before removing each directory
            live_ids = db.get_live_job_ids()
            if jid in live_ids:
                continue
            fcnt, fbytes = _measure_path_stats(entry)
            shutil.rmtree(entry, ignore_errors=True)
            if not entry.exists():
                reclaimed_bytes += fbytes
                removed_dirs.append(
                    {
                        "location": label,
                        "name": entry.name,
                        "job_id": jid,
                        "file_count": fcnt,
                        "size_bytes": fbytes,
                    }
                )
    db.optimize_db()
    return {
        "removed_count": len(removed_dirs),
        "reclaimed_bytes": reclaimed_bytes,
        "removed_dirs": removed_dirs,
        "skipped_live_ids": sorted(db.get_live_job_ids()),
        "optimized": True,
    }


async def backup_database_to_telegram(
    settings: Settings,
    db: Database,
    tg_manager: TelegramSessionManager | Any,
    *,
    upload_lock: asyncio.Lock | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Snapshot `archiver.db` online, verify `quick_check`, pack AES-256 `.7z`, upload, and clean temp files."""
    if not settings.zip_password:
        raise RuntimeError("ZIP_PASSWORD is required to encrypt the database backup.")
    if not settings.backup_channel:
        raise RuntimeError("BACKUP_CHANNEL is not configured.")
    db_path = Path(settings.db_path)
    if not db_path.exists():
        raise FileNotFoundError(f"Database file not found: {db_path}")

    check_disk_guard_or_raise(settings)
    seven_zip_exe = find_7zip_exe()
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    tmp_root = settings.staging_dir / f"db_backup_{ts}_{secrets.token_hex(4)}"
    snap_dir = tmp_root / "snapshot"
    arch_dir = tmp_root / "archive"
    snap_dir.mkdir(parents=True, exist_ok=True)
    arch_dir.mkdir(parents=True, exist_ok=True)

    snapshot_claim = DiskReservation(settings, get_free_disk_gb)
    try:
        try:
            wal_size = Path(str(db_path) + "-wal").stat().st_size
        except FileNotFoundError:
            wal_size = 0
        snapshot_claim.resize(db_path.stat().st_size + wal_size)
        snapshot_db = snap_dir / db_path.name

        def _create_verified_snapshot() -> tuple[int, str]:
            src_conn = sqlite3.connect(str(db_path), timeout=30.0)
            dst_conn = sqlite3.connect(str(snapshot_db))
            try:
                src_conn.backup(dst_conn)
                qc_rows = dst_conn.execute("PRAGMA quick_check;").fetchall()
            finally:
                dst_conn.close()
                src_conn.close()
            qc_vals = [str(r[0]) for r in qc_rows]
            if qc_vals != ["ok"]:
                raise RuntimeError(f"Snapshot integrity check failed: {qc_vals}")
            return int(snapshot_db.stat().st_size), "ok"

        snapshot_bytes, quick_check = await asyncio.to_thread(_create_verified_snapshot)
        snapshot_claim.resize(snapshot_bytes)
        try:
            await asyncio.to_thread(export_master_index_csv, db, snap_dir / "master_index.csv")
        except Exception:
            pass

        vol_split_mb = settings.effective_volume_size_mb
        archive_base = arch_dir / f"archiver_db_backup_{ts}.7z"
        snapshot_claim.resize(folder_size_bytes(snap_dir) + 1024**2)
        await run_7zip_pack_async(
            seven_zip_exe,
            snap_dir,
            archive_base,
            settings.zip_password,
            vol_split_mb,
        )
        # Clear unencrypted snapshot staging immediately before Telegram upload
        await asyncio.to_thread(clean_dir, snap_dir)
        snapshot_claim.close()

        volumes = sorted(arch_dir.glob(f"archiver_db_backup_{ts}.7z*"))
        if not volumes:
            raise RuntimeError("7-Zip produced no archive volume for database backup.")

        uploaded_records: list[dict[str, Any]] = []
        active_upload_lock = upload_lock if upload_lock is not None else get_telegram_upload_lock()
        mirrored_count = 0

        async def _upload_db_volumes(active_client: Any) -> Any:
            active_client = await _resolve_backup_channel_entity(
                active_client,
                tg_manager,
                settings.backup_channel,
            )
            fast_up = FastTelegramUploader(
                connections_per_file=int(getattr(settings, "tg_fast_upload_connections", 4)),
                min_file_bytes=int(float(getattr(settings, "tg_fast_upload_min_mb", 10.0)) * 1024 * 1024),
            )
            try:
                for idx, vol in enumerate(volumes, start=1):
                    v_size = int(vol.stat().st_size)
                    sent_msg, active_client = await upload_volume_with_watchdog(
                        client=active_client,
                        tg_manager=tg_manager,
                        backup_channel=settings.backup_channel,
                        vol=vol,
                        batch_num=0,
                        vol_index=idx,
                        vol_total=len(volumes),
                        fast_uploader=fast_up,
                        fast_upload_connections=int(getattr(settings, "tg_fast_upload_connections", 4)),
                        fast_upload_min_mb=float(getattr(settings, "tg_fast_upload_min_mb", 10.0)),
                        caption_override=f"Index DB Backup ({ts}) [{vol.name}]",
                    )
                    w_link, t_link = build_telegram_links(settings.backup_channel, sent_msg.id)
                    uploaded_records.append(
                        {
                            "volume_name": vol.name,
                            "volume_index": idx,
                            "size_bytes": v_size,
                            "telegram_msg_id": int(sent_msg.id),
                            "web_link": w_link,
                            "tg_link": t_link,
                        }
                    )
            finally:
                await fast_up.close()
            return active_client

        async with active_upload_lock:
            if client is not None:
                active_client = await _upload_db_volumes(client)
                mirrored_count = await auto_mirror_uploaded_volumes(
                    active_client, settings, db, uploaded_records
                )
            else:
                async with tg_manager.acquire() as acquired_client:
                    active_client = await _upload_db_volumes(acquired_client)
                    mirrored_count = await auto_mirror_uploaded_volumes(
                        active_client, settings, db, uploaded_records
                    )

        return {
            "ok": True,
            "timestamp": ts,
            "snapshot_bytes": snapshot_bytes,
            "encrypted": True,
            "encrypted_bytes": sum(r["size_bytes"] for r in uploaded_records),
            "quick_check": quick_check,
            "backup_channel": settings.backup_channel,
            "volumes": uploaded_records,
            "mirrored_count": mirrored_count,
        }
    finally:
        snapshot_claim.close()
        shutil.rmtree(tmp_root, ignore_errors=True)
