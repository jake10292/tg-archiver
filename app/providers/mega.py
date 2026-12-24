"""MEGA (mega.nz) provider: URL normalization, cancellable megatools CLI runner, and quota handling."""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import shutil
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterator
from urllib.parse import urlparse

from app.archiver_core import (
    StagedBundle,
    check_disk_guard_or_raise,
    ensure_bundle_info_txt,
    get_free_disk_gb,
    unpack_archives_in_dir_async,
)
from app.config import Settings
from app.disk_reservations import DiskReservation
from app.providers.base import (
    AuthSchema,
    BaseSiteProvider,
    FieldSchema,
    JobContext,
    ProviderSchema,
    parse_lines,
    sanitize_folder_name,
)

MEGA_HOSTS = {
    "mega.nz",
    "www.mega.nz",
    "mega.co.nz",
    "www.mega.co.nz",
    "mega.app",
    "www.mega.app",
}

TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]+$")
MODERN_PATH_RE = re.compile(r"^/(file|folder)/([A-Za-z0-9_-]{4,})$")
FOLDER_FRAG_RE = re.compile(
    r"^([A-Za-z0-9_-]{6,})(?:/(folder|file)/([A-Za-z0-9_-]{4,}))?$"
)
PROGRESS_LINE_RE = re.compile(r"([^\r\n:]{1,120}):\s*(\d+(?:\.\d+)?)%\s*-\s*([^\r\n]+)")
PROGRESS_BYTES_TOTAL_RE = re.compile(r"\bof\s+(\d+)\s+bytes\b", re.IGNORECASE)
ALREADY_EXISTS_RE = re.compile(
    r"^(?:ERROR:\s*|WARNING:\s*)?(?:(?:Local\s+)?File|Directory)\s+already\s+exists(?:\s+at|:)\s+(.+?)\s*$",
    re.IGNORECASE,
)
PRINT_NAME_FILE_RE = re.compile(r"^F\s+(.+?)\s*$")
DOWNLOADED_MARKER_RE = re.compile(r"^Downloaded\s+(.+?)\s*$")
DOWNLOAD_FAILED_RE = re.compile(
    r"^(?:ERROR:\s*)?Download failed for\s+(?:'([^']+)'|\"([^\"]+)\"|(.+?))(?::\s*(.*))?$",
    re.IGNORECASE,
)
MAC_MISMATCH_REASON_RE = re.compile(r"mac\s+mismatch|mac\s+calculator", re.IGNORECASE)
SKIPPED_MAC_MANIFEST_FILENAME = "mega_skipped_mac_mismatch.txt"
LS_LONG_ROW_RE = re.compile(
    r"^\s*\S+\s+\S+\s+(\d+)\s+(\d+|-)\s+\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}\s+(.+?)\s*$"
)
QUOTA_ERROR_PHRASES = (
    "bandwidth limit exceeded",
    "bandwidth limit",
    "over quota",
    "transfer quota",
    "quota exceeded",
    "eoverquota",
    "srv_eoverquota",
    "too many connections",
    "etoomanyconnections",
    "srv_etoomanyconnections",
    "http 402",
    "ebandwidth",
)
QUOTA_HTTP_509_RE = re.compile(r"(?:^|[^A-Za-z0-9_])509(?:[^A-Za-z0-9_]|$)")
TEMP_PARTIAL_SUFFIXES = (".part", ".tmp", ".crdownload")


class MegaQuotaError(RuntimeError):
    """Raised when MEGA reports a bandwidth / transfer quota error (e.g. HTTP 509)."""


@dataclass(frozen=True)
class MegaUrlInfo:
    raw_url: str
    normalized_url: str
    kind: str  # "file" | "folder"
    node_id: str
    decryption_key: str
    sub_kind: str = ""
    sub_id: str = ""


def is_mega_url(url: str) -> bool:
    """Return True if the string points to a mega.nz / mega.co.nz / mega.app host."""
    candidate = (url or "").strip()
    if not candidate:
        return False
    if not candidate.startswith(("http://", "https://")) and "/" in candidate:
        host_part = candidate.split("/", 1)[0].lower()
        if host_part in MEGA_HOSTS:
            candidate = f"https://{candidate}"
    try:
        parsed = urlparse(candidate)
    except Exception:
        return False
    return (parsed.hostname or "").lower() in MEGA_HOSTS


def parse_mega_url(raw_url: str) -> MegaUrlInfo:
    """Validate and normalize a MEGA file/folder URL (including legacy #! and #F! formats)."""
    text = (raw_url or "").strip()
    if not text:
        raise ValueError("Empty MEGA URL.")

    if not text.startswith(("http://", "https://")):
        first_seg = text.split("/", 1)[0].lower()
        if first_seg in MEGA_HOSTS:
            text = f"https://{text}"
        else:
            raise ValueError(f"Invalid MEGA URL scheme or host: {raw_url}")

    parsed = urlparse(text)
    host = (parsed.hostname or "").lower()
    if host not in MEGA_HOSTS:
        raise ValueError(f"Not a supported MEGA domain ({host or 'unknown'}): {raw_url}")

    path = parsed.path.rstrip("/")
    frag = (parsed.fragment or "").strip()

    # Legacy links: https://mega.nz/#!<id>!<key> or https://mega.nz/#F!<id>!<key>[!<sub_id>]
    if frag.startswith(("!", "F!")):
        legacy_candidate = frag
        m_legacy = re.match(
            r"^(F)?!([A-Za-z0-9_-]{4,})!([A-Za-z0-9_-]{6,})(?:!([A-Za-z0-9_-]{4,})|/(folder|file)/([A-Za-z0-9_-]{4,}))?$",
            legacy_candidate,
        )
        if not m_legacy:
            raise ValueError(
                f"Malformed legacy MEGA link or missing decryption key: {raw_url}"
            )
        is_folder = bool(m_legacy.group(1))
        root_id = m_legacy.group(2)
        key = m_legacy.group(3)
        sub_bang = m_legacy.group(4) or ""
        sub_kind = m_legacy.group(5) or ("folder" if sub_bang else "")
        sub_id = m_legacy.group(6) or sub_bang
        kind = "folder" if is_folder else "file"
        norm = f"https://mega.nz/{kind}/{root_id}#{key}"
        if is_folder and sub_kind and sub_id:
            norm = f"{norm}/{sub_kind}/{sub_id}"
        return MegaUrlInfo(
            raw_url=raw_url,
            normalized_url=norm,
            kind=kind,
            node_id=sub_id or root_id,
            decryption_key=key,
            sub_kind=sub_kind,
            sub_id=sub_id,
        )

    m_path = MODERN_PATH_RE.match(path)
    if not m_path:
        raise ValueError(
            f"Unsupported MEGA link path '{parsed.path}' (expected /file/<id>#<key> or /folder/<id>#<key>): {raw_url}"
        )

    kind, root_id = m_path.group(1), m_path.group(2)
    if not frag:
        raise ValueError(f"MEGA link is missing its decryption key after '#': {raw_url}")

    if kind == "file":
        if not TOKEN_RE.match(frag) or len(frag) < 6:
            raise ValueError(f"MEGA file link has a malformed or incomplete decryption key: {raw_url}")
        return MegaUrlInfo(
            raw_url=raw_url,
            normalized_url=f"https://mega.nz/file/{root_id}#{frag}",
            kind="file",
            node_id=root_id,
            decryption_key=frag,
        )

    m_folder = FOLDER_FRAG_RE.match(frag)
    if not m_folder:
        raise ValueError(f"MEGA folder link has a malformed or missing decryption key: {raw_url}")
    key = m_folder.group(1)
    sub_kind = m_folder.group(2) or ""
    sub_id = m_folder.group(3) or ""
    norm = f"https://mega.nz/folder/{root_id}#{key}"
    if sub_kind and sub_id:
        norm = f"{norm}/{sub_kind}/{sub_id}"
    return MegaUrlInfo(
        raw_url=raw_url,
        normalized_url=norm,
        kind="folder",
        node_id=sub_id or root_id,
        decryption_key=key,
        sub_kind=sub_kind,
        sub_id=sub_id,
    )


def normalize_mega_url(raw_url: str) -> str:
    return parse_mega_url(raw_url).normalized_url


def find_megatools_executable(settings: Settings | None = None) -> tuple[str, str]:
    """Return (executable_path, cli_type) preferring megatools >= 1.11, falling back to megadl/mega-get."""
    candidates: list[str] = []
    if settings and settings.megatools_path:
        candidates.append(settings.megatools_path)
    elif env_mega := (os.getenv("MEGATOOLS_PATH") or "").strip():
        candidates.append(env_mega)
    for name in ("megatools", "/usr/local/bin/megatools", "megadl", "mega-get"):
        resolved = shutil.which(name) if "/" not in name else (name if Path(name).exists() else None)
        if resolved and resolved not in candidates:
            candidates.append(resolved)

    for exe in candidates:
        p = Path(exe)
        if p.exists():
            base = p.name.lower()
            if "mega-get" in base:
                return str(p), "mega-get"
            if base == "megadl":
                return str(p), "megadl"
            return str(p), "megatools"

    raise FileNotFoundError(
        "megatools binary not found. Install megatools >= 1.11 or configure MEGATOOLS_PATH."
    )


@contextlib.contextmanager
def temporary_mega_config_file(
    *,
    email: str = "",
    password: str = "",
    proxy: str = "",
) -> Iterator[Path | None]:
    """Write a temporary 0600 megatools INI config when email/password or proxy is configured."""
    clean_email = (email or "").replace("\r", "").replace("\n", "").strip()
    clean_password = (password or "").replace("\r", "").replace("\n", "")
    clean_proxy = (proxy or "").replace("\r", "").replace("\n", "").strip()

    if not ((clean_email and clean_password) or clean_proxy):
        yield None
        return

    lines: list[str] = []
    if clean_email and clean_password:
        escaped_pw = clean_password.replace("\\", "\\\\")
        lines.extend(["[Login]", f"Username = {clean_email}", f"Password = {escaped_pw}", ""])
    if clean_proxy:
        lines.extend(["[Network]", f"Proxy = {clean_proxy}", ""])

    tmp = tempfile.NamedTemporaryFile(
        mode="w", suffix=".megarc", prefix="tg_archiver_mega_", delete=False, encoding="utf-8"
    )
    tmp_path = Path(tmp.name)
    try:
        tmp.write("\n".join(lines))
        tmp.close()
        os.chmod(tmp_path, 0o600)
        yield tmp_path
    finally:
        tmp_path.unlink(missing_ok=True)


def is_mega_quota_error(output_lines: list[str]) -> bool:
    """Return True when megatools output lines indicate a MEGA bandwidth/transfer quota limit."""
    non_progress = [ln for ln in output_lines if not PROGRESS_LINE_RE.search(ln)]
    haystack = non_progress if non_progress else output_lines
    joined = "\n".join(haystack[-40:]).lower()
    if any(phrase in joined for phrase in QUOTA_ERROR_PHRASES):
        return True
    return bool(QUOTA_HTTP_509_RE.search(joined))


def classify_megatools_error(output_lines: list[str], returncode: int) -> Exception:
    """Inspect megatools stderr/stdout for quota limits, MAC errors, dead links, or auth errors."""
    non_progress = [ln for ln in output_lines if not PROGRESS_LINE_RE.search(ln)]
    non_dup = [ln for ln in non_progress if not ALREADY_EXISTS_RE.match(ln)]
    haystack = non_dup if non_dup else non_progress
    if not haystack:
        haystack = list(output_lines)

    error_lines = [
        ln
        for ln in haystack
        if ln.lstrip().startswith("ERROR:")
        or "download failed" in ln.lower()
        or "api call" in ln.lower()
        or "mac mismatch" in ln.lower()
    ]
    joined = "\n".join(haystack[-40:]).strip()
    low = joined.lower()
    if is_mega_quota_error(haystack):
        return MegaQuotaError(
            "MEGA transfer quota exceeded (509 Bandwidth Limit Exceeded). "
            "Wait for IP quota reset or configure MEGA_EMAIL / MEGA_PROXY in .env or MEGA Auth Settings."
        )
    tail = (
        error_lines[-1]
        if error_lines
        else (haystack[-1] if haystack else f"exit code {returncode}")
    )
    if MAC_MISMATCH_REASON_RE.search(low):
        return RuntimeError(f"MEGA decryption failed (MAC mismatch): {tail}")
    if (
        "enoent" in low
        or "ekey" in low
        or "not found" in low
        or "decryption" in low
        or "invalid key" in low
        or "erange" in low
        or "eaccess" in low
        or "removed" in low
        or "expired" in low
        or "404" in low
    ):
        return RuntimeError(f"MEGA link unavailable, deleted, or invalid decryption key ({tail}).")
    return RuntimeError(f"MEGA download failed (exit {returncode}): {tail}")


class _QuotaPassAborted(Exception):
    """Internal control exception raised when a download pass stops on MEGA quota."""

    def __init__(self, *, completed_files: int, removed_incomplete: int, error: MegaQuotaError):
        self.completed_files = completed_files
        self.removed_incomplete = removed_incomplete
        self.error = error
        super().__init__(str(error))


class _MacMismatchAbort(Exception):
    """Internal control exception raised when only per-file MAC mismatch error(s) failed a pass."""

    def __init__(
        self,
        *,
        failed_refs: list[str],
        failed_lines: list[str],
        printed_names: list[str],
        completed_files: int,
        removed_incomplete: int,
        error: Exception,
    ):
        self.failed_refs = failed_refs
        self.failed_lines = failed_lines
        self.printed_names = printed_names
        self.completed_files = completed_files
        self.removed_incomplete = removed_incomplete
        self.error = error
        super().__init__(str(error))


def _is_temp_partial_file(path: Path) -> bool:
    name_low = path.name.lower()
    return name_low.startswith(".megatmp.") or name_low.endswith(TEMP_PARTIAL_SUFFIXES)


def _real_staging_files(dest_dir: Path) -> list[Path]:
    if not dest_dir.exists():
        return []
    return [
        p
        for p in dest_dir.rglob("*")
        if p.is_file()
        and p.name not in {"info.txt", SKIPPED_MAC_MANIFEST_FILENAME}
        and not _is_temp_partial_file(p)
    ]


def _match_local_paths(dest_dir: Path, raw_ref: str) -> list[Path]:
    """Resolve a path/filename emitted by megatools to existing regular files inside dest_dir."""
    ref = (raw_ref or "").strip().strip("'\"")
    if not ref or not dest_dir.exists():
        return []
    dest_resolved = dest_dir.resolve()
    cand = Path(ref)
    if cand.is_absolute():
        try:
            cand_res = cand.resolve()
            cand_res.relative_to(dest_resolved)
            if cand_res.is_file():
                return [cand_res]
        except Exception:
            pass
    rel_clean = ref.lstrip("/").replace("\\", "/")
    direct = dest_dir / rel_clean
    try:
        direct_res = direct.resolve()
        direct_res.relative_to(dest_resolved)
        if direct_res.is_file():
            return [direct_res]
    except Exception:
        pass

    matches: list[Path] = []
    ref_base = Path(rel_clean).name
    has_slash = "/" in rel_clean
    for p in dest_dir.rglob("*"):
        if not p.is_file():
            continue
        rel_pos = p.relative_to(dest_dir).as_posix()
        if rel_pos == rel_clean or (has_slash and rel_pos.endswith(f"/{rel_clean}")):
            matches.append(p.resolve())
        elif not has_slash and p.name == ref_base:
            matches.append(p.resolve())
    return matches


def _parse_mega_ls_long(output: str) -> dict[str, int]:
    """Parse `megatools ls -R -l` rows into {rel_path: expected_bytes}."""
    manifest: dict[str, int] = {}
    for line in (output or "").splitlines():
        m = LS_LONG_ROW_RE.match(line)
        if not m:
            continue
        node_type, size_str, raw_path = m.group(1), m.group(2), m.group(3)
        if node_type != "0" or not size_str.isdigit():
            continue
        rel = raw_path.strip().lstrip("/").replace("\\", "/")
        if rel:
            manifest[rel] = int(size_str)
    return manifest


def _lookup_manifest_size(manifest: dict[str, int], rel_pos: str) -> int | None:
    if not manifest:
        return None
    if rel_pos in manifest:
        return manifest[rel_pos]
    for m_rel, sz in manifest.items():
        if m_rel.endswith(f"/{rel_pos}") or rel_pos.endswith(f"/{m_rel}"):
            return sz
    return None


def _manifest_all_complete(dest_dir: Path, manifest: dict[str, int]) -> bool:
    if not manifest:
        return False
    files = _real_staging_files(dest_dir)
    if len(files) < len(manifest):
        return False
    by_rel = {p.relative_to(dest_dir).as_posix(): p.stat().st_size for p in files}
    for m_rel, expected in manifest.items():
        actual = by_rel.get(m_rel)
        if actual is None:
            for rel_pos, sz in by_rel.items():
                if m_rel.endswith(f"/{rel_pos}") or rel_pos.endswith(f"/{m_rel}"):
                    actual = sz
                    break
        if actual is None or actual != expected:
            return False
    return True


async def _terminate_subprocess(proc: Any) -> None:
    """Terminate a child subprocess cleanly, escalating to SIGKILL if it ignores SIGTERM."""
    if proc is None or proc.returncode is not None:
        return
    try:
        proc.terminate()
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
    except ProcessLookupError:
        pass


async def fetch_mega_manifest(
    *,
    exe: str,
    cli_kind: str,
    normalized_url: str,
    cfg_path: Path | None,
    dest_dir: Path,
) -> dict[str, int]:
    """Best-effort `megatools ls -R -l` query to map expected relative paths and byte sizes."""
    if cli_kind != "megatools":
        return {}
    cmd = [exe, "ls", "-R", "-l", "--no-ask-password"]
    if cfg_path is not None:
        cmd.extend(["--config", str(cfg_path)])
    else:
        cmd.append("--ignore-config-file")
    cmd.append(normalized_url)
    proc = None
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=str(dest_dir),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        out_b, _ = await asyncio.wait_for(proc.communicate(), timeout=20.0)
        if proc.returncode != 0:
            return {}
        return _parse_mega_ls_long(out_b.decode("utf-8", errors="replace"))
    except asyncio.CancelledError:
        await _terminate_subprocess(proc)
        raise
    except Exception:
        await _terminate_subprocess(proc)
        return {}


def _cleanup_incomplete_mega_files(
    dest_dir: Path,
    *,
    manifest: dict[str, int],
    verified_paths: set[Path],
    completed_refs: set[str],
    inflight_refs: set[str],
    failed_refs: set[str],
    expected_bytes_hints: dict[str, int],
) -> int:
    """Remove only temp/0-byte/truncated/interrupted files in dest_dir while preserving complete files."""
    if not dest_dir.exists():
        return 0
    removed = 0

    # Resolve confirmed completed & suspect/interrupted path sets
    for ref in completed_refs:
        for mp in _match_local_paths(dest_dir, ref):
            verified_paths.add(mp)

    suspect_paths: set[Path] = set()
    for ref in failed_refs | (inflight_refs - completed_refs):
        for mp in _match_local_paths(dest_dir, ref):
            if mp not in verified_paths:
                suspect_paths.add(mp)

    for p in list(dest_dir.rglob("*")):
        if not p.is_file() or p.name == "info.txt":
            continue
        p_res = p.resolve()
        try:
            size = p.stat().st_size
        except OSError:
            continue

        if _is_temp_partial_file(p) or size == 0:
            p.unlink(missing_ok=True)
            verified_paths.discard(p_res)
            removed += 1
            continue

        rel_pos = p.relative_to(dest_dir).as_posix()
        expected = _lookup_manifest_size(manifest, rel_pos)
        if expected is None:
            expected = expected_bytes_hints.get(rel_pos) or expected_bytes_hints.get(p.name)

        if manifest:
            if expected is not None:
                if size == expected:
                    verified_paths.add(p_res)
                else:
                    p.unlink(missing_ok=True)
                    verified_paths.discard(p_res)
                    removed += 1
            elif p_res in suspect_paths:
                p.unlink(missing_ok=True)
                verified_paths.discard(p_res)
                removed += 1
            continue

        if expected is not None and size < expected:
            p.unlink(missing_ok=True)
            verified_paths.discard(p_res)
            removed += 1
        elif p_res in suspect_paths:
            p.unlink(missing_ok=True)
            verified_paths.discard(p_res)
            removed += 1
        else:
            verified_paths.add(p_res)

    return removed


def _format_duration_short(seconds: float) -> str:
    sec = max(1, int(round(seconds)))
    if sec < 60:
        return f"{sec}s"
    mins = max(1, int(round(sec / 60.0)))
    if mins < 60:
        return f"{mins}m"
    hours = sec / 3600.0
    return f"{hours:.1f}h"


def _format_hours_label(hours: float) -> str:
    if abs(hours - round(hours)) < 0.05:
        return f"{int(round(hours))}h"
    return f"{hours:.1f}h"


def _build_megatools_dl_cmd(
    *,
    exe: str,
    cli_kind: str,
    normalized_url: str,
    dest_dir: Path,
    cfg_path: Path | None,
) -> list[str]:
    if cli_kind == "megatools":
        cmd = [exe, "dl", "--path", str(dest_dir), "--print-names", "--no-ask-password"]
        if cfg_path is not None:
            cmd.extend(["--config", str(cfg_path)])
        else:
            cmd.append("--ignore-config-file")
        cmd.append(normalized_url)
        return cmd
    if cli_kind == "megadl":
        cmd = [exe, "--path", str(dest_dir), "--print-names", "--no-ask-password"]
        if cfg_path is not None:
            cmd.extend(["--config", str(cfg_path)])
        else:
            cmd.append("--ignore-config-file")
        cmd.append(normalized_url)
        return cmd
    return [exe, normalized_url, str(dest_dir)]


async def _run_megatools_dl_pass(
    *,
    exe: str,
    cli_kind: str,
    normalized_url: str,
    dest_dir: Path,
    cfg_path: Path | None,
    manifest: dict[str, int],
    verified_paths: set[Path],
    log_cb: Callable[[str], Awaitable[None]],
    progress_cb: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> list[str]:
    """Execute one megatools download pass inside dest_dir without deleting files on quota abort."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    cmd = _build_megatools_dl_cmd(
        exe=exe,
        cli_kind=cli_kind,
        normalized_url=normalized_url,
        dest_dir=dest_dir,
        cfg_path=cfg_path,
    )
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(dest_dir),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )

    output_lines: list[str] = []
    printed_names: list[str] = []
    completed_refs: set[str] = set()
    inflight_refs: set[str] = set()
    failed_refs: set[str] = set()
    mac_mismatch_refs: list[str] = []
    mac_mismatch_lines: list[str] = []
    other_fatal_lines: list[str] = []
    expected_bytes_hints: dict[str, int] = {}
    skipped_existing_count = 0
    pending_100_ref = ""
    last_pct_logged = -10.0
    last_log_ts = 0.0

    def _promote_pending_100() -> None:
        nonlocal pending_100_ref
        if pending_100_ref and pending_100_ref not in failed_refs:
            completed_refs.add(pending_100_ref)
            inflight_refs.discard(pending_100_ref)
        pending_100_ref = ""

    async def _handle_line(raw_line: str) -> None:
        nonlocal last_pct_logged, last_log_ts, skipped_existing_count, pending_100_ref
        line = raw_line.strip()
        if not line:
            return
        output_lines.append(line)

        m_exists = ALREADY_EXISTS_RE.match(line)
        if m_exists:
            _promote_pending_100()
            skipped_existing_count += 1
            exists_ref = m_exists.group(1).strip()
            printed_names.append(exists_ref)
            for mp in _match_local_paths(dest_dir, exists_ref):
                verified_paths.add(mp)
            return

        m_prog = PROGRESS_LINE_RE.search(line)
        if m_prog:
            fname = m_prog.group(1).strip()
            pct = float(m_prog.group(2))
            rest = m_prog.group(3).strip()
            m_total_b = PROGRESS_BYTES_TOTAL_RE.search(rest)
            if m_total_b:
                expected_bytes_hints[fname] = int(m_total_b.group(1))

            if pending_100_ref and pending_100_ref != fname:
                _promote_pending_100()

            rest_low = rest.lower()
            if "done " in rest_low or rest_low.startswith("done"):
                completed_refs.add(fname)
                inflight_refs.discard(fname)
                pending_100_ref = ""
            elif pct >= 100.0:
                pending_100_ref = fname
            else:
                inflight_refs.add(fname)
                completed_refs.discard(fname)
                if pending_100_ref == fname:
                    pending_100_ref = ""

            now_ts = time.monotonic()
            if pct - last_pct_logged >= 5.0 or now_ts - last_log_ts >= 5.0 or pct >= 99.9:
                last_pct_logged = pct
                last_log_ts = now_ts
                await log_cb(f"[MEGA] {fname}: {pct:.1f}% - {rest}")
                if progress_cb:
                    await progress_cb(
                        {
                            "stage": "downloading",
                            "percent": round(pct, 1),
                            "volume_name": fname,
                            "status_text": "",
                        }
                    )
            return

        m_fail = DOWNLOAD_FAILED_RE.match(line)
        if m_fail:
            bad_ref = (m_fail.group(1) or m_fail.group(2) or m_fail.group(3) or "").strip()
            fail_reason = (m_fail.group(4) or line).strip()
            if pending_100_ref == bad_ref:
                pending_100_ref = ""
            if bad_ref:
                failed_refs.add(bad_ref)
                completed_refs.discard(bad_ref)
                for mp in _match_local_paths(dest_dir, bad_ref):
                    verified_paths.discard(mp)
            if MAC_MISMATCH_REASON_RE.search(fail_reason) or MAC_MISMATCH_REASON_RE.search(line):
                if bad_ref and bad_ref not in mac_mismatch_refs:
                    mac_mismatch_refs.append(bad_ref)
                mac_mismatch_lines.append(line)
            else:
                other_fatal_lines.append(line)
            await log_cb(f"[MEGA] {line}")
            return

        m_f = PRINT_NAME_FILE_RE.match(line)
        if m_f:
            _promote_pending_100()
            fpath = m_f.group(1).strip()
            printed_names.append(fpath)
            completed_refs.add(fpath)
            inflight_refs.discard(fpath)
            for mp in _match_local_paths(dest_dir, fpath):
                verified_paths.add(mp)
            await log_cb(f"[MEGA] {line}")
            return

        m_dl = DOWNLOADED_MARKER_RE.match(line)
        if m_dl:
            _promote_pending_100()
            dpath = m_dl.group(1).strip()
            printed_names.append(dpath)
            completed_refs.add(dpath)
            inflight_refs.discard(dpath)
            for mp in _match_local_paths(dest_dir, dpath):
                verified_paths.add(mp)
            await log_cb(f"[MEGA] {line}")
            return

        if not line.startswith("ERROR:") and not line.startswith("WARNING:"):
            _promote_pending_100()
            printed_names.append(line)
        elif line.startswith("ERROR:") or "api call" in line.lower():
            if MAC_MISMATCH_REASON_RE.search(line):
                mac_mismatch_lines.append(line)
            else:
                other_fatal_lines.append(line)
        await log_cb(f"[MEGA] {line}")

    try:
        assert proc.stdout is not None
        buf = ""
        while True:
            if check_control:
                await check_control()
            try:
                chunk = await asyncio.wait_for(proc.stdout.read(4096), timeout=1.0)
            except asyncio.TimeoutError:
                if proc.returncode is not None:
                    break
                continue
            if not chunk:
                if buf.strip():
                    await _handle_line(buf)
                break

            buf += chunk.decode("utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")
            while "\n" in buf:
                raw_line, buf = buf.split("\n", 1)
                await _handle_line(raw_line)

        rc = await proc.wait()
        if is_mega_quota_error(output_lines):
            removed_cnt = _cleanup_incomplete_mega_files(
                dest_dir,
                manifest=manifest,
                verified_paths=verified_paths,
                completed_refs=completed_refs,
                inflight_refs=inflight_refs,
                failed_refs=failed_refs,
                expected_bytes_hints=expected_bytes_hints,
            )
            if manifest and _manifest_all_complete(dest_dir, manifest):
                if skipped_existing_count > 0:
                    await log_cb(
                        f"[MEGA] Resuming: skipped {skipped_existing_count} completed file(s)"
                    )
                return printed_names
            kept_cnt = len(_real_staging_files(dest_dir))
            raise _QuotaPassAborted(
                completed_files=kept_cnt,
                removed_incomplete=removed_cnt,
                error=classify_megatools_error(output_lines, rc),  # type: ignore[arg-type]
            )

        _promote_pending_100()
        if other_fatal_lines:
            raise classify_megatools_error(output_lines, rc)

        if mac_mismatch_lines:
            removed_cnt = _cleanup_incomplete_mega_files(
                dest_dir,
                manifest=manifest,
                verified_paths=verified_paths,
                completed_refs=completed_refs,
                inflight_refs=inflight_refs,
                failed_refs=failed_refs,
                expected_bytes_hints=expected_bytes_hints,
            )
            if skipped_existing_count > 0:
                await log_cb(f"[MEGA] Resuming: skipped {skipped_existing_count} completed file(s)")
            raise _MacMismatchAbort(
                failed_refs=mac_mismatch_refs or ["unknown_file"],
                failed_lines=mac_mismatch_lines,
                printed_names=list(dict.fromkeys(printed_names)),
                completed_files=len(_real_staging_files(dest_dir)),
                removed_incomplete=removed_cnt,
                error=classify_megatools_error(output_lines, rc),
            )

        if rc != 0:
            if skipped_existing_count > 0:
                if manifest:
                    if not _manifest_all_complete(dest_dir, manifest):
                        raise RuntimeError(
                            f"MEGA resume pass incomplete after skipping {skipped_existing_count} file(s) (exit {rc})."
                        )
                else:
                    leftovers = [
                        p
                        for p in dest_dir.rglob("*")
                        if p.is_file() and (_is_temp_partial_file(p) or p.stat().st_size == 0)
                    ]
                    if leftovers or not _real_staging_files(dest_dir):
                        raise classify_megatools_error(output_lines, rc)
                await log_cb(
                    f"[MEGA] Resuming: skipped {skipped_existing_count} completed file(s)"
                )
                return printed_names
            raise classify_megatools_error(output_lines, rc)

        if skipped_existing_count > 0:
            await log_cb(f"[MEGA] Resuming: skipped {skipped_existing_count} completed file(s)")
        return printed_names
    except (_QuotaPassAborted, _MacMismatchAbort):
        raise
    except BaseException:
        await _terminate_subprocess(proc)
        raise


async def run_megatools_dl(
    *,
    url: str,
    dest_dir: Path,
    settings: Settings | None = None,
    email: str = "",
    password: str = "",
    proxy: str = "",
    log_cb: Callable[[str], Awaitable[None]],
    progress_cb: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
    get_control_state: Callable[[], dict[str, Any]] | None = None,
    quota_state: dict[str, float] | None = None,
    retry_interval_sec: float | None = None,
    max_wait_sec: float | None = None,
    poll_step_sec: float = 1.0,
) -> list[str]:
    """Download a normalized MEGA link in-place with automatic 509 quota pause-and-resume."""
    info = parse_mega_url(url)
    exe, cli_kind = find_megatools_executable(settings)
    dest_dir.mkdir(parents=True, exist_ok=True)

    retry_sec = (
        float(retry_interval_sec)
        if retry_interval_sec is not None
        else float((settings.mega_quota_retry_minutes if settings else 30) * 60)
    )
    retry_sec = max(0.05, retry_sec)
    max_wait_s = (
        max(0.01, float(max_wait_sec))
        if max_wait_sec is not None
        else max(1.0, float((settings.mega_quota_max_wait_hours if settings else 24) * 3600))
    )
    step_sec = max(0.02, float(poll_step_sec))
    shared_quota = quota_state if quota_state is not None else {"waited_sec": 0.0}
    verified_paths: set[Path] = set()
    mac_retry_limit = max(0, min(3, int(getattr(settings, "mega_mac_mismatch_retries", 1) if settings else 1)))
    skip_mac_mismatch = bool(getattr(settings, "mega_skip_mac_mismatch", True) if settings else True)
    mac_retry_count = 0

    with temporary_mega_config_file(email=email, password=password, proxy=proxy) as cfg_path:
        try:
            manifest = await fetch_mega_manifest(
                exe=exe,
                cli_kind=cli_kind,
                normalized_url=info.normalized_url,
                cfg_path=cfg_path,
                dest_dir=dest_dir,
            )
            if manifest:
                await log_cb(f"[MEGA] Remote manifest: {len(manifest)} file(s) expected.")

            while True:
                if check_control:
                    await check_control()
                try:
                    claim = DiskReservation(settings, get_free_disk_gb) if settings and manifest else None
                    try:
                        if claim:
                            done = sum(p.stat().st_size for p in _real_staging_files(dest_dir))
                            claim.resize(sum(manifest.values()) - done)
                        return list(
                            dict.fromkeys(
                                await _run_megatools_dl_pass(
                                    exe=exe,
                                    cli_kind=cli_kind,
                                    normalized_url=info.normalized_url,
                                    dest_dir=dest_dir,
                                    cfg_path=cfg_path,
                                    manifest=manifest,
                                    verified_paths=verified_paths,
                                    log_cb=log_cb,
                                    progress_cb=progress_cb,
                                    check_control=check_control,
                                )
                            )
                        )
                    finally:
                        # Quota cooldowns must not block other writers.
                        if claim:
                            claim.close()
                except _MacMismatchAbort as mac_abort:
                    # Each pass already omits completed files. Bound retries for
                    # the entire URL even when the set of failed files changes.
                    if mac_retry_count < mac_retry_limit:
                        mac_retry_count += 1
                        await log_cb(
                            f"[MEGA] Per-file MAC mismatch on {len(mac_abort.failed_refs)} file(s); "
                            f"retrying pass ({mac_retry_count}/{mac_retry_limit}) while keeping {mac_abort.completed_files:,} valid file(s)..."
                        )
                        if check_control:
                            await check_control()
                        await asyncio.sleep(min(1.0, step_sec * 2.0))
                        continue

                    valid_files = _real_staging_files(dest_dir)
                    if skip_mac_mismatch and len(valid_files) >= 1:
                        sample_names = ", ".join(Path(r).name for r in mac_abort.failed_refs[:5])
                        more = f", +{len(mac_abort.failed_refs) - 5} more" if len(mac_abort.failed_refs) > 5 else ""
                        await log_cb(
                            f"[MEGA] Warning: skipped {len(mac_abort.failed_refs)} file(s) with persistent MAC mismatch "
                            f"({sample_names}{more}); continuing with {len(valid_files):,} valid file(s)."
                        )
                        manifest_path = dest_dir / SKIPPED_MAC_MANIFEST_FILENAME
                        manifest_lines = [
                            f"MEGA Skipped Files (Persistent MAC Mismatch)",
                            f"URL: {info.normalized_url}",
                            f"Recorded (UTC): {datetime.now(timezone.utc).isoformat()}",
                            f"Skipped files ({len(mac_abort.failed_refs)}):",
                            *[f"  - {ref}" for ref in mac_abort.failed_refs],
                            "",
                            "Raw megatools errors:",
                            *[f"  {ln}" for ln in mac_abort.failed_lines[:50]],
                        ]
                        manifest_path.write_text("\n".join(manifest_lines) + "\n", encoding="utf-8")
                        return list(
                            dict.fromkeys(
                                [*mac_abort.printed_names, *[str(p) for p in valid_files]]
                            )
                        )
                    raise mac_abort.error
                except _QuotaPassAborted as aborted:
                    waited_so_far = float(shared_quota.get("waited_sec", 0.0))
                    remaining_budget = max_wait_s - waited_so_far
                    if remaining_budget <= 1e-6:
                        max_h_lbl = _format_hours_label(max_wait_s / 3600.0)
                        await log_cb(
                            f"[MEGA] Quota wait limit reached (waited {waited_so_far / 3600.0:.2f}h / {max_h_lbl}). Failing job."
                        )
                        raise MegaQuotaError(
                            f"MEGA transfer quota exceeded cumulative max wait limit ({max_h_lbl})."
                        ) from aborted.error

                    wait_chunk = min(retry_sec, remaining_budget)
                    min_free_gb = settings.disk_guard_min_free_gb if settings else 15.0
                    try:
                        free_gb = get_free_disk_gb(dest_dir)
                        if free_gb <= min_free_gb + 2.0:
                            await log_cb(
                                f"[MEGA] Warning: Free disk space ({free_gb:.2f} GB) is close to DISK_GUARD_MIN_FREE_GB "
                                f"({min_free_gb:.1f} GB) while keeping {aborted.completed_files} staged file(s) during quota wait."
                            )
                    except Exception:
                        pass

                    max_h_lbl = _format_hours_label(max_wait_s / 3600.0)
                    retry_lbl = _format_duration_short(wait_chunk)
                    waited_h_lbl = f"{waited_so_far / 3600.0:.1f}h"
                    status_text = (
                        f"MEGA 509 quota limit — keeping {aborted.completed_files} completed file(s), "
                        f"retrying in {retry_lbl} (waited {waited_h_lbl} / {max_h_lbl})"
                    )
                    trunc_note = (
                        f" (removed {aborted.removed_incomplete} incomplete file(s))"
                        if aborted.removed_incomplete
                        else ""
                    )
                    await log_cb(f"[MEGA] {status_text}{trunc_note}.")
                    if progress_cb:
                        await progress_cb(
                            {
                                "stage": "quota_wait",
                                "status_text": status_text,
                                "completed_files": aborted.completed_files,
                                "retry_in_sec": int(round(wait_chunk)),
                                "waited_hours": round(waited_so_far / 3600.0, 2),
                                "max_wait_hours": round(max_wait_s / 3600.0, 2),
                            }
                        )

                    init_resume_cnt = (get_control_state() or {}).get("resume_count", 0) if get_control_state else 0
                    slept = 0.0
                    last_prog_tick = 0.0
                    manual_probe = False
                    while slept < wait_chunk:
                        if check_control:
                            await check_control()
                        if get_control_state:
                            cur_cnt = get_control_state().get("resume_count", 0)
                            if cur_cnt > init_resume_cnt:
                                manual_probe = True
                                break
                        tick = min(step_sec, wait_chunk - slept)
                        await asyncio.sleep(tick)
                        slept += tick
                        shared_quota["waited_sec"] = waited_so_far + slept
                        if check_control:
                            await check_control()
                        if get_control_state:
                            cur_cnt = get_control_state().get("resume_count", 0)
                            if cur_cnt > init_resume_cnt:
                                manual_probe = True
                                break
                        if progress_cb and (slept - last_prog_tick) >= 30.0 and slept < wait_chunk:
                            last_prog_tick = slept
                            rem_lbl = _format_duration_short(wait_chunk - slept)
                            w_lbl = f"{shared_quota['waited_sec'] / 3600.0:.1f}h"
                            upd_text = (
                                f"MEGA 509 quota limit — keeping {aborted.completed_files} completed file(s), "
                                f"retrying in {rem_lbl} (waited {w_lbl} / {max_h_lbl})"
                            )
                            await progress_cb(
                                {
                                    "stage": "quota_wait",
                                    "status_text": upd_text,
                                    "completed_files": aborted.completed_files,
                                    "retry_in_sec": max(1, int(round(wait_chunk - slept))),
                                    "waited_hours": round(shared_quota["waited_sec"] / 3600.0, 2),
                                    "max_wait_hours": round(max_wait_s / 3600.0, 2),
                                }
                            )

                    if manual_probe:
                        await log_cb("[MEGA] Manual resume detected during quota wait — retrying download immediately...")
                    else:
                        await log_cb("[MEGA] Quota wait interval elapsed — resuming download into existing folder...")
                    if progress_cb:
                        await progress_cb({"stage": "downloading", "status_text": ""})
        except BaseException:
            shutil.rmtree(dest_dir, ignore_errors=True)
            raise


class MegaProvider(BaseSiteProvider):
    """Built-in MEGA (mega.nz) file & folder downloader using megatools >= 1.11."""

    def get_schema(self) -> ProviderSchema:
        return ProviderSchema(
            site_key="mega",
            display_name="MEGA",
            icon="☁️",
            description="Download public mega.nz files and nested folders (with decryption key) directly into Telegram or local storage.",
            provider_type="builtin",
            base_url="https://mega.nz",
            auth=AuthSchema(
                supports_cookies=False,
                cookies_primary=False,
                cookies_help="MEGA public links work anonymously without cookies.",
                login_fields=[
                    FieldSchema(
                        key="mega_email",
                        label="MEGA Account Email (Optional)",
                        type="text",
                        placeholder="user@example.com",
                        help="Optional MEGA account email (saved encrypted) to override .env MEGA_EMAIL.",
                    ),
                    FieldSchema(
                        key="mega_password",
                        label="MEGA Account Password (Optional)",
                        type="password",
                        help="Optional MEGA account password (saved encrypted) to override .env MEGA_PASSWORD.",
                    ),
                    FieldSchema(
                        key="mega_proxy",
                        label="Proxy URL (Optional)",
                        type="text",
                        placeholder="socks5://127.0.0.1:9050",
                        help="Optional HTTP or SOCKS5 proxy to route MEGA downloads when hitting IP transfer limits.",
                    ),
                ],
                supports_test_login=True,
            ),
            params=[
                FieldSchema(
                    key="urls",
                    label="MEGA File / Folder URLs (one per line)",
                    type="textarea",
                    required=True,
                    placeholder="https://mega.nz/file/<id>#<key>\nhttps://mega.nz/folder/<id>#<key>",
                    help="Paste one or more mega.nz, mega.co.nz, or mega.app links including the decryption key after #.",
                ),
                FieldSchema(
                    key="set_title",
                    label="Custom Set Title (Optional)",
                    type="text",
                    placeholder="e.g. Creator Summer Set",
                    help="Optional title shown in Archive Browser and used for the staged folder name.",
                ),
                FieldSchema(
                    key="creator_override",
                    label="Creator Name / Tag (Optional)",
                    type="text",
                    placeholder="#CreatorName",
                    help="Optional #creator tag so you can filter and find this archive quickly.",
                ),
                FieldSchema(
                    key="tags",
                    label="Tags (Optional)",
                    type="text",
                    placeholder="#photography #mega",
                    help="Optional space-separated #tags stored on this archived set.",
                ),
                FieldSchema(
                    key="archive_password",
                    label="Archive Password (Optional)",
                    type="text",
                    placeholder="Password for encrypted .zip / .rar / .7z files",
                    help="Optional password used to unpack downloaded archives for previews.",
                    advanced=True,
                ),
                FieldSchema(
                    key="unpack_archives",
                    label="Auto-extract .zip / .rar / .7z for previews",
                    type="boolean",
                    default=True,
                    help="Extract downloaded archives before re-packing so individual photos/videos generate Archive Browser thumbnails.",
                    advanced=True,
                ),
            ],
            supports_ai_mode=False,
            default_destination="telegram",
            submit_label="▶ Queue Download",
        )

    def validate_params(self, params: dict[str, Any]) -> None:
        urls = parse_lines(params.get("urls"))
        if not urls:
            raise ValueError("Please provide at least one MEGA file or folder URL.")
        for url in urls:
            parse_mega_url(url)

    def validate_auth(self, creds: dict[str, Any] | None) -> dict[str, Any]:
        c_dict = (creds or {}).get("credentials") or {}
        has_account = bool((c_dict.get("mega_email") or "").strip() and c_dict.get("mega_password"))
        has_proxy = bool((c_dict.get("mega_proxy") or "").strip())
        if has_account or has_proxy:
            return {
                "configured": True,
                "valid": True,
                "summary": "Custom MEGA account / proxy saved",
                "cookie_meta": {},
            }
        return {
            "configured": False,
            "valid": True,
            "summary": "Ready (anonymous / .env defaults)",
            "cookie_meta": {},
        }

    async def test_login(self, creds: dict[str, Any] | None, client: Any) -> dict[str, Any]:
        auth_info = self.validate_auth(creds)
        try:
            exe, kind = find_megatools_executable()
            proc = await asyncio.create_subprocess_exec(
                exe,
                "--version",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            out_b, _ = await proc.communicate()
            ver = out_b.decode("utf-8", errors="replace").splitlines()[0] if out_b else kind
            return {
                "ok": proc.returncode == 0,
                "message": f"{ver} ready ({auth_info['summary']})",
                "details": auth_info,
            }
        except Exception as exc:
            return {
                "ok": False,
                "message": f"MEGA CLI check failed: {exc}",
                "details": auth_info,
            }

    async def run_job(
        self,
        ctx: JobContext,
        params: dict[str, Any],
        creds: dict[str, Any] | None,
    ) -> list[StagedBundle]:
        urls = parse_lines(params.get("urls"))
        if not urls:
            raise ValueError("Please provide at least one MEGA file or folder URL.")
        parsed_urls = [parse_mega_url(u) for u in urls]

        c_dict = (creds or {}).get("credentials") or {}
        email = str(c_dict.get("mega_email") or ctx.settings.mega_email or "").strip()
        password = str(c_dict.get("mega_password") or ctx.settings.mega_password or "")
        proxy = str(c_dict.get("mega_proxy") or ctx.settings.mega_proxy or "").strip()

        custom_title = str(params.get("set_title") or "").strip()
        creator_tag = str(params.get("creator_override") or "").strip()
        if creator_tag and not creator_tag.startswith("#"):
            creator_tag = f"#{creator_tag}"
        raw_tags = str(params.get("tags") or "").strip()
        unpack_archives = bool(params.get("unpack_archives", True))
        archive_pw = str(params.get("archive_password") or "").strip()
        tag_tokens = [
            t if t.startswith("#") else f"#{t}"
            for t in raw_tags.split()
            if t.strip()
        ]
        if creator_tag and creator_tag not in tag_tokens:
            tag_tokens.insert(0, creator_tag)
        if "#mega" not in [t.lower() for t in tag_tokens]:
            tag_tokens.append("#mega")
        merged_tags = " ".join(dict.fromkeys(tag_tokens))

        raw_mega_cap = int(getattr(ctx.settings, "mega_max_thumbs_per_set", 0) or 0)
        mega_thumb_cap = raw_mega_cap if raw_mega_cap > 0 else None

        bundles: list[StagedBundle] = []
        date_prefix = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        quota_state: dict[str, float] = {"waited_sec": 0.0}

        for idx, info in enumerate(parsed_urls, start=1):
            await ctx.check_control()
            check_disk_guard_or_raise(ctx.settings)

            base_slug = custom_title if (custom_title and len(parsed_urls) == 1) else f"{custom_title + '_' if custom_title else ''}{info.kind}_{info.node_id}"
            temp_dir_name = sanitize_folder_name(f"{date_prefix}_{idx:02d}_{base_slug}")
            work_dir = ctx.staging_dir / temp_dir_name
            await ctx.log(f"[MEGA] Downloading ({idx}/{len(parsed_urls)}): {info.normalized_url}")

            await run_megatools_dl(
                url=info.normalized_url,
                dest_dir=work_dir,
                settings=ctx.settings,
                email=email,
                password=password,
                proxy=proxy,
                log_cb=ctx.log,
                progress_cb=ctx.emit_progress,
                check_control=ctx.check_control,
                get_control_state=ctx.get_control_state,
                quota_state=quota_state,
            )

            inner_title = ""
            if unpack_archives:
                _cnt, inner_title = await unpack_archives_in_dir_async(
                    work_dir,
                    settings=ctx.settings,
                    passwords=[archive_pw] if archive_pw else [],
                    max_depth=2,
                    log_cb=ctx.log,
                    check_control=ctx.check_control,
                )

            files = [
                p
                for p in work_dir.rglob("*")
                if p.is_file() and p.name not in {"info.txt", SKIPPED_MAC_MANIFEST_FILENAME}
            ]
            if not files:
                raise RuntimeError(f"MEGA download produced no files for {info.normalized_url}")

            # Derive human-readable folder/set title from downloaded root directory or filename
            top_entries = [
                p for p in work_dir.iterdir() if p.name not in {"info.txt", SKIPPED_MAC_MANIFEST_FILENAME}
            ]
            detected_name = inner_title
            if not detected_name and len(top_entries) == 1:
                detected_name = top_entries[0].name if top_entries[0].is_dir() else top_entries[0].stem
            elif not detected_name and top_entries:
                detected_name = custom_title or f"MEGA {info.kind} ({info.node_id})"

            if ctx.update_metadata and detected_name:
                await ctx.update_metadata({"resolved_title": detected_name})

            display_title = custom_title or detected_name or f"mega_{info.node_id}"
            final_folder_name = sanitize_folder_name(f"{date_prefix}_{display_title}")
            final_dir = work_dir
            candidate_dir = ctx.staging_dir / final_folder_name
            if candidate_dir != work_dir and not candidate_dir.exists():
                work_dir.rename(candidate_dir)
                final_dir = candidate_dir

            # Check free disk space again before returning for 7-Zip packing
            check_disk_guard_or_raise(ctx.settings)

            bundle = StagedBundle(
                folder_name=final_dir.name,
                staging_path=final_dir,
                source_site="mega",
                source_url=info.normalized_url,
                post_date=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                file_count=len(files),
                caption=f"{display_title} ({len(files)} file{'s' if len(files) != 1 else ''})",
                creator_name=creator_tag,
                all_tags=merged_tags,
                set_group_key=f"mega:{info.node_id}",
                max_thumbs=mega_thumb_cap,
            )
            ensure_bundle_info_txt(bundle)
            bundles.append(bundle)
            await ctx.log(f"[MEGA] Staged {len(files)} file(s) in '{final_dir.name}'.")

        return bundles
