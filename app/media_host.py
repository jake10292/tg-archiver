"""Media Host helpers: MIME/dimension detection, expiry calculation, HTTP Range & zip streaming."""

from __future__ import annotations

import html
import json
import mimetypes
import secrets
import shutil
import struct
import subprocess
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import quote

from fastapi import HTTPException, Request
from fastapi.responses import Response, StreamingResponse
from PIL import Image

from app.config import Settings
from app.db import Database, utc_now_iso

EXTRA_MIME_TYPES = {
    ".webp": "image/webp",
    ".avif": "image/avif",
    ".mp4": "video/mp4",
    ".m4v": "video/mp4",
    ".mov": "video/quicktime",
    ".webm": "video/webm",
    ".mkv": "video/x-matroska",
    ".7z": "application/x-7z-compressed",
    ".rar": "application/vnd.rar",
    ".zip": "application/zip",
}

CHUNK_SIZE = 128 * 1024


def generate_short_id(length: int = 8) -> str:
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    return "".join(secrets.choice(alphabet) for _ in range(length))


def sanitize_relpath(relpath: str) -> Path:
    """Sanitize a client-supplied relative path against directory traversal."""
    cleaned = (relpath or "").replace("\\", "/").strip().lstrip("/")
    parts = [p for p in cleaned.split("/") if p and p not in {".", ".."}]
    if not parts:
        raise ValueError("Invalid empty file path.")
    return Path(*parts)


def compute_expiry_iso(choice: str | None) -> str | None:
    c = (choice or "7d").strip().lower()
    if c in {"never", "none", ""}:
        return None
    hours_map = {"24h": 24, "1d": 24, "7d": 24 * 7, "14d": 24 * 14}
    hours = hours_map.get(c, 24 * 7)
    return (datetime.now(timezone.utc) + timedelta(hours=hours)).isoformat()


def is_hosted_item_expired(item: dict[str, Any]) -> bool:
    exp = item.get("expires_at")
    if not exp:
        return False
    return str(exp) <= utc_now_iso()


def _probe_mp4_dimensions(file_path: Path) -> tuple[int | None, int | None]:
    """Read video width/height from MP4/MOV `tkhd` box without external tools."""
    try:
        data = file_path.read_bytes() if file_path.stat().st_size <= 2 * 1024 * 1024 else None
        if data is None:
            with file_path.open("rb") as f:
                head = f.read(512 * 1024)
                f.seek(max(0, file_path.stat().st_size - 512 * 1024))
                tail = f.read(512 * 1024)
            data = head + tail

        idx = 0
        while True:
            pos = data.find(b"tkhd", idx)
            if pos == -1 or pos < 4:
                break
            idx = pos + 4
            version = data[pos + 4]
            offset = pos + 4 + (88 if version == 1 else 76)
            if offset + 8 <= len(data):
                w_fixed, h_fixed = struct.unpack(">II", data[offset : offset + 8])
                w, h = w_fixed >> 16, h_fixed >> 16
                if 16 <= w <= 16384 and 16 <= h <= 16384:
                    return int(w), int(h)
    except Exception:
        pass
    return None, None


def find_ffmpeg_exe() -> str | None:
    found = shutil.which("ffmpeg")
    if found:
        return found
    for candidate in ("/usr/local/bin/ffmpeg", "/usr/bin/ffmpeg"):
        if Path(candidate).exists():
            return candidate
    return None


def find_ffprobe_exe() -> str | None:
    found = shutil.which("ffprobe")
    if found:
        return found
    for candidate in ("/usr/local/bin/ffprobe", "/usr/bin/ffprobe"):
        if Path(candidate).exists():
            return candidate
    return None


def probe_video_metadata(file_path: Path) -> dict[str, Any]:
    """Probe video dimensions, duration, codecs, and pixel format via ffprobe (best-effort)."""
    meta: dict[str, Any] = {
        "width": None,
        "height": None,
        "duration": None,
        "video_codec": None,
        "pix_fmt": None,
        "audio_codec": None,
    }
    ffprobe = find_ffprobe_exe()
    if ffprobe and file_path.exists():
        try:
            res = subprocess.run(
                [
                    ffprobe,
                    "-v",
                    "error",
                    "-show_entries",
                    "format=duration:stream=codec_type,codec_name,pix_fmt,width,height",
                    "-of",
                    "json",
                    str(file_path),
                ],
                capture_output=True,
                text=True,
                timeout=12,
                check=False,
            )
            if res.returncode == 0:
                parsed = json.loads(res.stdout or "{}")
                dur_raw = (parsed.get("format") or {}).get("duration")
                if dur_raw not in (None, "", "N/A"):
                    try:
                        meta["duration"] = float(dur_raw)
                    except ValueError:
                        pass
                for s in parsed.get("streams") or []:
                    stype = s.get("codec_type")
                    if stype == "video" and meta["video_codec"] is None:
                        if s.get("width") and s.get("height"):
                            meta["width"] = int(s["width"])
                            meta["height"] = int(s["height"])
                        if s.get("codec_name"):
                            meta["video_codec"] = str(s["codec_name"]).lower()
                        if s.get("pix_fmt"):
                            meta["pix_fmt"] = str(s["pix_fmt"]).lower()
                    elif stype == "audio" and meta["audio_codec"] is None:
                        if s.get("codec_name"):
                            meta["audio_codec"] = str(s["codec_name"]).lower()
        except Exception:
            pass

    if (meta["width"] is None or meta["height"] is None) and file_path.suffix.lower() in {
        ".mp4",
        ".m4v",
        ".mov",
    }:
        w, h = _probe_mp4_dimensions(file_path)
        meta["width"] = meta["width"] or w
        meta["height"] = meta["height"] or h
    return meta


def needs_discord_embed_transcode(
    file_path: Path,
    mime_type: str,
    size_bytes: int,
    *,
    meta: dict[str, Any] | None = None,
    discord_embed_max_mb: float = 80.0,
    size_trigger_mb: float = 45.0,
) -> bool:
    """Return True if a video needs a background H.264/AAC faststart embed preview."""
    if not (mime_type or "").startswith("video/"):
        return False

    info = meta if meta is not None else probe_video_metadata(file_path)
    ext = file_path.suffix.lower()
    size_mb = size_bytes / (1024 * 1024)
    vcodec = str(info.get("video_codec") or "").lower()
    pix_fmt = str(info.get("pix_fmt") or "").lower()
    acodec = str(info.get("audio_codec") or "").lower()

    is_mp4_container = ext in {".mp4", ".m4v"}
    is_compatible_h264 = (
        is_mp4_container
        and vcodec == "h264"
        and (not pix_fmt or pix_fmt == "yuv420p")
        and (not acodec or acodec in {"aac", "mp3"})
    )
    if is_compatible_h264:
        return size_mb > discord_embed_max_mb

    # Non-MP4 container or non-H.264 codec (HEVC, VP9, AV1, etc.) always benefits from transcode,
    # except tiny synthetic payloads with no detected video stream in unit tests.
    if vcodec:
        return True
    if not is_mp4_container:
        return True
    return size_mb > size_trigger_mb


def compute_embed_encode_params(
    size_bytes: int,
    duration_sec: float | None,
    width: int | None,
    height: int | None,
    *,
    target_mb: float = 58.0,
    size_trigger_mb: float = 45.0,
) -> dict[str, Any]:
    """Calculate target bitrate and scaling so `<id>_embed.mp4` lands cleanly around 45-75 MB."""
    size_mb = size_bytes / (1024 * 1024)
    dur = max(1.0, float(duration_sec or 60.0))
    audio_kbps = 96 if dur > 1800 else 128

    if size_mb > size_trigger_mb:
        eff_target_mb = target_mb
        use_crf = False
    else:
        eff_target_mb = min(target_mb, max(8.0, size_mb * 1.15))
        use_crf = True

    total_kbps = int((eff_target_mb * 8192) / dur)
    video_kbps = max(250, min(8000, total_kbps - audio_kbps))
    scale_720p = bool(
        (height and height > 720)
        or (width and width > 1280)
        or (size_mb > size_trigger_mb and video_kbps < 2500)
    )
    return {
        "target_mb": eff_target_mb,
        "duration": dur,
        "video_kbps": video_kbps,
        "audio_kbps": audio_kbps,
        "scale_720p": scale_720p,
        "use_crf": use_crf,
    }


def transcode_discord_embed(
    input_path: Path,
    output_path: Path,
    *,
    size_bytes: int | None = None,
    meta: dict[str, Any] | None = None,
    timeout_sec: int = 1800,
) -> bool:
    """Transcode `input_path` to a Discord-compatible H.264/AAC faststart MP4 (`output_path`)."""
    ffmpeg = find_ffmpeg_exe()
    if not ffmpeg or not input_path.exists():
        return False

    info = meta if meta is not None else probe_video_metadata(input_path)
    orig_size = size_bytes if size_bytes is not None else input_path.stat().st_size
    params = compute_embed_encode_params(
        orig_size,
        info.get("duration"),
        info.get("width"),
        info.get("height"),
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_out = output_path.with_name(f"{output_path.stem}.tmp.mp4")
    tmp_out.unlink(missing_ok=True)

    if params["scale_720p"]:
        vf = (
            "scale='min(1280,iw)':'min(720,ih)':force_original_aspect_ratio=decrease,"
            "scale=trunc(iw/2)*2:trunc(ih/2)*2"
        )
    else:
        vf = "scale=trunc(iw/2)*2:trunc(ih/2)*2"

    cmd = [
        ffmpeg,
        "-y",
        "-i",
        str(input_path),
        "-vf",
        vf,
        "-c:v",
        "libx264",
        "-preset",
        "veryfast",
        "-pix_fmt",
        "yuv420p",
    ]
    vkbps = params["video_kbps"]
    if params["use_crf"]:
        cmd.extend(["-crf", "23", "-maxrate", f"{vkbps}k", "-bufsize", f"{vkbps * 2}k"])
    else:
        cmd.extend(
            ["-b:v", f"{vkbps}k", "-maxrate", f"{int(vkbps * 1.2)}k", "-bufsize", f"{vkbps * 2}k"]
        )
    cmd.extend(
        [
            "-c:a",
            "aac",
            "-b:a",
            f"{params['audio_kbps']}k",
            "-ac",
            "2",
            "-movflags",
            "+faststart",
            str(tmp_out),
        ]
    )

    try:
        res = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
        if res.returncode == 0 and tmp_out.exists() and tmp_out.stat().st_size > 0:
            tmp_out.replace(output_path)
            return True
    except Exception:
        pass

    tmp_out.unlink(missing_ok=True)
    return False


def resolve_embed_path(settings: Settings, item: dict[str, Any]) -> Path | None:
    """Resolve optional `<id>_embed.mp4` preview path safely inside hosted_media_dir."""
    rel = str(item.get("embed_relpath") or "").strip()
    if not rel:
        return None
    root = settings.hosted_media_dir.resolve()
    target = (root / rel).resolve()
    if root != target and root not in target.parents:
        return None
    if target.exists() and target.is_file() and target.stat().st_size > 0:
        return target
    return None


def _probe_video_dimensions_ffprobe(file_path: Path) -> tuple[int | None, int | None]:
    info = probe_video_metadata(file_path)
    return info["width"], info["height"]


def extract_video_thumbnail(video_path: Path, thumb_path: Path) -> bool:
    """Extract a JPEG preview thumbnail from `video_path` using ffmpeg (best-effort)."""
    ffmpeg = find_ffmpeg_exe()
    if not ffmpeg or not video_path.exists():
        return False
    thumb_path.parent.mkdir(parents=True, exist_ok=True)
    for seek in ("00:00:01", "00:00:00"):
        try:
            res = subprocess.run(
                [
                    ffmpeg,
                    "-y",
                    "-ss",
                    seek,
                    "-i",
                    str(video_path),
                    "-vframes",
                    "1",
                    "-q:v",
                    "3",
                    "-vf",
                    "scale='min(1280,iw)':-2",
                    str(thumb_path),
                ],
                capture_output=True,
                timeout=15,
                check=False,
            )
            if res.returncode == 0 and thumb_path.exists() and thumb_path.stat().st_size > 0:
                return True
        except Exception:
            pass
    thumb_path.unlink(missing_ok=True)
    return False


def get_video_thumbnail_path(settings: Settings, item: dict[str, Any]) -> Path | None:
    """Return cached JPEG thumbnail path for a hosted video, generating lazily if needed."""
    if item.get("is_bundle") or not (item.get("mime_type") or "").startswith("video/"):
        return None
    thumb_path = settings.hosted_media_dir / item["short_id"] / "thumb.jpg"
    if thumb_path.exists() and thumb_path.stat().st_size > 0:
        return thumb_path
    try:
        video_path = resolve_hosted_path(settings, item)
    except ValueError:
        return None
    if extract_video_thumbnail(video_path, thumb_path):
        return thumb_path
    return None


def get_video_thumbnail_info(
    settings: Settings, item: dict[str, Any]
) -> tuple[Path, int | None, int | None] | None:
    """Return (thumb_path, width, height) for a hosted video, extracting lazily if needed."""
    thumb_path = get_video_thumbnail_path(settings, item)
    if thumb_path is None:
        return None
    try:
        with Image.open(thumb_path) as im:
            return thumb_path, int(im.width), int(im.height)
    except Exception:
        return thumb_path, item.get("width"), item.get("height")


def get_media_extension(item: dict[str, Any]) -> str:
    """Return a clean lowercase file extension (e.g. '.mp4') for stream alias URLs."""
    ext = Path(str(item.get("original_filename") or "")).suffix.lower()
    if ext and ext in EXTRA_MIME_TYPES:
        return ext
    mime = (item.get("mime_type") or "").lower()
    mime_map = {
        "video/mp4": ".mp4",
        "video/webm": ".webm",
        "video/quicktime": ".mov",
        "video/x-matroska": ".mkv",
        "image/png": ".png",
        "image/jpeg": ".jpg",
        "image/webp": ".webp",
        "image/gif": ".gif",
    }
    return mime_map.get(mime, ext if ext.startswith(".") and ext[1:].isalnum() else "")


def detect_media_info(file_path: Path) -> tuple[str, int | None, int | None]:
    """Return (mime_type, width, height) for a hosted file."""
    ext = file_path.suffix.lower()
    mime = EXTRA_MIME_TYPES.get(ext) or mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
    width: int | None = None
    height: int | None = None
    if mime.startswith("image/"):
        try:
            with Image.open(file_path) as im:
                width, height = im.size
        except Exception:
            pass
    elif mime.startswith("video/"):
        width, height = _probe_video_dimensions_ffprobe(file_path)
        if (width is None or height is None) and ext in {".mp4", ".m4v", ".mov"}:
            width, height = _probe_mp4_dimensions(file_path)
    return mime, width, height


def resolve_hosted_path(settings: Settings, item: dict[str, Any]) -> Path:
    root = settings.hosted_media_dir.resolve()
    target = (root / item["storage_relpath"]).resolve()
    if root != target and root not in target.parents:
        raise ValueError("Resolved path escapes hosted_media_dir.")
    return target


def delete_hosted_item_and_files(settings: Settings, db: Database, short_id: str) -> bool:
    deleted = db.delete_hosted_media(short_id)
    if not deleted:
        return False
    item_dir = settings.hosted_media_dir / short_id
    shutil.rmtree(item_dir, ignore_errors=True)
    return True


def purge_expired_hosted_media(settings: Settings, db: Database) -> int:
    expired = db.list_expired_hosted_media(utc_now_iso())
    count = 0
    for item in expired:
        if delete_hosted_item_and_files(settings, db, item["short_id"]):
            count += 1
    return count


def parse_http_range(range_header: str, file_size: int) -> tuple[int, int]:
    """Parse HTTP `Range: bytes=start-end` header into inclusive (start, end)."""
    if not range_header.startswith("bytes="):
        raise ValueError("Unsupported range unit")
    spec = range_header[6:].split(",", 1)[0].strip()
    if "-" not in spec:
        raise ValueError("Malformed range header")
    start_s, end_s = spec.split("-", 1)
    if start_s == "" and end_s == "":
        raise ValueError("Empty range")
    if start_s == "":
        suffix_len = int(end_s)
        if suffix_len <= 0:
            raise ValueError("Invalid suffix length")
        start = max(0, file_size - suffix_len)
        end = file_size - 1
    else:
        start = int(start_s)
        end = int(end_s) if end_s else file_size - 1

    if start < 0 or end < start or start >= file_size:
        raise ValueError("Range out of bounds")
    end = min(end, file_size - 1)
    return start, end


def _iter_file_range(path: Path, start: int, end: int) -> Iterator[bytes]:
    remaining = end - start + 1
    with path.open("rb") as f:
        f.seek(start)
        while remaining > 0:
            chunk = f.read(min(CHUNK_SIZE, remaining))
            if not chunk:
                break
            remaining -= len(chunk)
            yield chunk


class _StreamingZipBuffer:
    """File-like write buffer allowing zipfile.ZipFile(ZIP_STORED) to stream without RAM buildup."""

    def __init__(self) -> None:
        self._buf = bytearray()

    def write(self, data: bytes) -> int:
        self._buf.extend(data)
        return len(data)

    def tell(self) -> int:
        # Track virtual stream offset so ZipFile computes local/central directory offsets
        return self._offset

    def flush(self) -> None:
        pass

    def drain(self) -> bytes:
        out = bytes(self._buf)
        self._buf.clear()
        return out


class _OffsetTrackingZipBuffer(_StreamingZipBuffer):
    def __init__(self) -> None:
        super().__init__()
        self._offset = 0

    def write(self, data: bytes) -> int:
        n = super().write(data)
        self._offset += n
        return n


def stream_folder_as_zip(folder_path: Path) -> Iterator[bytes]:
    """Stream an uncompressed ZIP archive of `folder_path` directly to HTTP clients."""
    buf = _OffsetTrackingZipBuffer()
    files = sorted(p for p in folder_path.rglob("*") if p.is_file())
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_STORED) as zf:
        for file_path in files:
            arcname = file_path.relative_to(folder_path).as_posix()
            zinfo = zipfile.ZipInfo.from_file(file_path, arcname=arcname)
            with zf.open(zinfo, mode="w") as dest, file_path.open("rb") as src:
                while True:
                    chunk = src.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    dest.write(chunk)
                    out = buf.drain()
                    if out:
                        yield out
            out = buf.drain()
            if out:
                yield out
    final = buf.drain()
    if final:
        yield final


def _content_disposition_attachment(filename: str) -> str:
    ascii_fallback = filename.encode("ascii", "ignore").decode("ascii").replace('"', "_") or "download"
    utf8_quoted = quote(filename, safe="")
    return f'attachment; filename="{ascii_fallback}"; filename*=UTF-8\'\'{utf8_quoted}'


def build_media_response(
    item: dict[str, Any],
    target_path: Path,
    request: Request,
    *,
    as_attachment: bool,
    mime_override: str | None = None,
    force_single_file: bool = False,
) -> Response:
    """Serve single files with HTTP HEAD & Range (206) support, or stream bundles as .zip."""
    if not target_path.exists():
        raise HTTPException(status_code=404, detail="Hosted file missing from disk.")

    is_head = request.method.upper() == "HEAD"

    if not force_single_file and (item["is_bundle"] or target_path.is_dir()):
        zip_name = f"{item['original_filename']}.zip"
        headers = {"Content-Disposition": _content_disposition_attachment(zip_name)}
        if is_head:
            return Response(status_code=200, media_type="application/zip", headers=headers)
        return StreamingResponse(
            stream_folder_as_zip(target_path),
            media_type="application/zip",
            headers=headers,
        )

    file_size = target_path.stat().st_size
    mime_type = mime_override or item.get("mime_type") or "application/octet-stream"
    headers: dict[str, str] = {"Accept-Ranges": "bytes"}
    if as_attachment:
        headers["Content-Disposition"] = _content_disposition_attachment(item["original_filename"])

    range_hdr = request.headers.get("range")
    if range_hdr and file_size > 0:
        try:
            start, end = parse_http_range(range_hdr.strip(), file_size)
        except ValueError as exc:
            raise HTTPException(
                status_code=416,
                detail=str(exc),
                headers={"Content-Range": f"bytes */{file_size}"},
            ) from exc
        content_len = end - start + 1
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
        headers["Content-Length"] = str(content_len)
        if is_head:
            return Response(status_code=206, media_type=mime_type, headers=headers)
        return StreamingResponse(
            _iter_file_range(target_path, start, end),
            status_code=206,
            media_type=mime_type,
            headers=headers,
        )

    headers["Content-Length"] = str(file_size)
    if is_head:
        return Response(status_code=200, media_type=mime_type, headers=headers)
    return StreamingResponse(
        _iter_file_range(target_path, 0, max(0, file_size - 1)) if file_size > 0 else iter([b""]),
        status_code=200,
        media_type=mime_type,
        headers=headers,
    )


def build_opengraph_html(
    item: dict[str, Any],
    base_url: str,
    discord_embed_max_mb: float,
    *,
    has_thumb: bool = False,
    thumb_dims: tuple[int | None, int | None] | None = None,
) -> str:
    """Render clean OpenGraph + Twitter Card HTML preview page for Discord embeds & browser downloads."""
    sid = html.escape(item["short_id"])
    title = html.escape(item["original_filename"])
    size_mb = item["size_bytes"] / (1024 * 1024)
    size_label = f"{size_mb:.1f} MB" if size_mb >= 1 else f"{item['size_bytes'] / 1024:.1f} KB"

    ext = get_media_extension(item)
    raw_url = f"{base_url}/m/{sid}/raw"
    stream_url = f"{base_url}/m/{sid}/raw{ext}" if ext else raw_url
    thumb_url = f"{base_url}/m/{sid}/thumb"
    page_url = f"{base_url}/m/{sid}"

    mime = item.get("mime_type") or "application/octet-stream"
    is_image = not item["is_bundle"] and mime.startswith("image/")
    is_video = not item["is_bundle"] and mime.startswith("video/")

    has_embed = bool(item.get("embed_relpath")) and int(item.get("embed_size_bytes") or 0) > 0
    embed_limit_bytes = discord_embed_max_mb * 1024 * 1024
    if has_embed:
        embed_stream_url = f"{base_url}/m/{sid}/{sid}_embed.mp4"
        embed_player_src = f"/m/{sid}/{sid}_embed.mp4"
        embed_mime = "video/mp4"
        within_discord_limit = int(item.get("embed_size_bytes") or 0) <= embed_limit_bytes
    else:
        embed_stream_url = stream_url
        embed_player_src = f"/m/{sid}/raw{ext}"
        embed_mime = mime
        within_discord_limit = item["size_bytes"] <= embed_limit_bytes

    def _append_thumb_tags(tags_out: list[str]) -> None:
        tags_out.extend([
            f'<meta property="og:image" content="{html.escape(thumb_url)}" />',
            f'<meta property="og:image:secure_url" content="{html.escape(thumb_url)}" />',
            '<meta property="og:image:type" content="image/jpeg" />',
            f'<meta name="twitter:image" content="{html.escape(thumb_url)}" />',
        ])
        tw = thumb_dims[0] if thumb_dims else item.get("width")
        th = thumb_dims[1] if thumb_dims else item.get("height")
        if tw and th:
            tags_out.extend([
                f'<meta property="og:image:width" content="{int(tw)}" />',
                f'<meta property="og:image:height" content="{int(th)}" />',
            ])

    og_tags = [
        '<meta property="og:site_name" content="tg_archiver Media Share" />',
        f'<meta property="og:title" content="{title}" />',
        f'<meta property="og:url" content="{html.escape(page_url)}" />',
    ]

    if is_image:
        og_tags.extend([
            '<meta property="og:type" content="website" />',
            f'<meta property="og:description" content="Image ({size_label})" />',
            f'<meta property="og:image" content="{html.escape(raw_url)}" />',
            f'<meta property="og:image:secure_url" content="{html.escape(raw_url)}" />',
            f'<meta property="og:image:type" content="{html.escape(mime)}" />',
            '<meta name="twitter:card" content="summary_large_image" />',
            f'<meta name="twitter:image" content="{html.escape(raw_url)}" />',
        ])
        if item.get("width") and item.get("height"):
            og_tags.extend([
                f'<meta property="og:image:width" content="{int(item["width"])}" />',
                f'<meta property="og:image:height" content="{int(item["height"])}" />',
            ])
    elif is_video and within_discord_limit:
        og_tags.extend([
            '<meta property="og:type" content="video.other" />',
            f'<meta property="og:description" content="Video ({size_label})" />',
            f'<meta property="og:video" content="{html.escape(embed_stream_url)}" />',
            f'<meta property="og:video:url" content="{html.escape(embed_stream_url)}" />',
            f'<meta property="og:video:secure_url" content="{html.escape(embed_stream_url)}" />',
            f'<meta property="og:video:type" content="{html.escape(embed_mime)}" />',
            '<meta name="twitter:card" content="player" />',
            f'<meta name="twitter:player:stream" content="{html.escape(embed_stream_url)}" />',
        ])
        if item.get("width") and item.get("height"):
            w, h = int(item["width"]), int(item["height"])
            og_tags.extend([
                f'<meta property="og:video:width" content="{w}" />',
                f'<meta property="og:video:height" content="{h}" />',
                f'<meta name="twitter:player:width" content="{w}" />',
                f'<meta name="twitter:player:height" content="{h}" />',
            ])
        if has_thumb:
            _append_thumb_tags(og_tags)
    else:
        if is_video and item.get("embed_status") == "pending":
            desc = f"Video ({size_label}) — Discord embed preview is generating; refresh shortly or click to download."
        elif is_video:
            desc = f"Video ({size_label}) — exceeds {discord_embed_max_mb:g} MB inline embed limit; click to download."
        else:
            desc = f"{'Folder Bundle' if item['is_bundle'] else 'File'} ({item['file_count']} files · {size_label})"
        og_tags.extend([
            '<meta property="og:type" content="website" />',
            f'<meta property="og:description" content="{html.escape(desc)}" />',
            f'<meta name="twitter:card" content="{"summary_large_image" if (is_video and has_thumb) else "summary"}" />',
        ])
        if is_video and has_thumb:
            _append_thumb_tags(og_tags)

    if is_image:
        preview_html = f'<img src="/m/{sid}/raw" alt="{title}" style="max-width:100%;max-height:75vh;border-radius:8px;" />'
    elif is_video:
        preview_html = f'<video controls playsinline preload="metadata" style="max-width:100%;max-height:75vh;border-radius:8px;" src="{html.escape(embed_player_src)}"></video>'
    else:
        preview_html = f'<p style="color:#8b949e;">{"Folder / Multi-file bundle" if item["is_bundle"] else "Archive / Binary file"} ({item["file_count"]} file(s) · {size_label})</p>'

    meta_block = "\n  ".join(og_tags)
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{title}</title>
  {meta_block}
  <style>
    body {{ margin:0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; background:#0d1117; color:#e6edf3; display:flex; align-items:center; justify-content:center; min-height:100vh; padding:20px; }}
    .card {{ background:#161b22; border:1px solid #2d3643; border-radius:12px; padding:22px; max-width:900px; width:100%; text-align:center; }}
    h1 {{ margin:0 0 8px; font-size:1.15rem; word-break:break-all; }}
    .meta {{ color:#8b949e; font-size:0.85rem; margin-bottom:16px; }}
    .btn {{ display:inline-block; margin-top:16px; background:#1f6feb; color:#fff; text-decoration:none; padding:10px 18px; border-radius:8px; font-weight:600; }}
    .btn:hover {{ background:#388bfd; }}
  </style>
</head>
<body>
  <div class="card">
    <h1>{title}</h1>
    <div class="meta">{size_label} · {html.escape(mime)}</div>
    <div>{preview_html}</div>
    <div><a class="btn" href="/m/{sid}/download">⬇ Download</a></div>
  </div>
</body>
</html>"""
