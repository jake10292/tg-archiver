"""Lightweight preview thumbnail extraction, WebP compression, and storage helpers."""

from __future__ import annotations

import io
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any

from PIL import Image, ImageOps

from app.config import Settings
from app.media_host import find_ffmpeg_exe

THUMB_MAX_SIDE = 320
THUMB_WEBP_QUALITY = 70

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".avif", ".tif", ".tiff"}
VIDEO_EXTS = {".mp4", ".m4v", ".mov", ".webm", ".mkv", ".avi", ".flv", ".wmv", ".ts"}
SKIP_FILENAMES = {"info.txt", "mirrors.txt", "mega_skipped_mac_mismatch.txt", "thumbs.db", ".ds_store"}

_NAT_SPLIT_RE = re.compile(r"(\d+)")
_TG_MSG_FILENAME_RE = re.compile(
    r"^\d+_\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}_id(\d+)(?:\.[^.]+)?$",
    re.IGNORECASE,
)


def _natural_sort_key(rel: Path) -> tuple[tuple[tuple[int, int, str], ...], ...]:
    parts_key: list[tuple[tuple[int, int, str], ...]] = []
    for seg in rel.parts:
        seg_key: list[tuple[int, int, str]] = []
        for tok in _NAT_SPLIT_RE.split(seg):
            if not tok:
                continue
            if tok.isdigit():
                seg_key.append((0, int(tok), tok))
            else:
                seg_key.append((1, 0, tok.lower()))
        parts_key.append(tuple(seg_key))
    return tuple(parts_key)


def _parse_telegram_msg_id(filename: str) -> int | None:
    m = _TG_MSG_FILENAME_RE.match(filename or "")
    if not m:
        return None
    try:
        mid = int(m.group(1))
        return mid if mid > 0 else None
    except ValueError:
        return None


def resolve_thumb_path(settings: Settings, thumb_relpath: str | None) -> Path | None:
    """Resolve `thumb_relpath` safely within `settings.thumbnails_dir`, returning Path if it exists."""
    rel = str(thumb_relpath or "").strip()
    if not rel:
        return None
    root = settings.thumbnails_dir.resolve()
    target = (root / rel).resolve()
    if root != target and root not in target.parents:
        return None
    if target.exists() and target.is_file() and target.stat().st_size > 0:
        return target
    return None


def delete_thumb_file(settings: Settings, thumb_relpath: str | None) -> bool:
    """Safely unlink an archive thumbnail inside `settings.thumbnails_dir` if present."""
    path = resolve_thumb_path(settings, thumb_relpath)
    if path is None:
        return False
    try:
        path.unlink(missing_ok=True)
        return True
    except OSError:
        return False


def delete_thumb_dir_for_set(settings: Settings, set_id: int) -> bool:
    """Safely remove `thumbnails/set_<set_id>` directory inside `settings.thumbnails_dir`."""
    try:
        root = settings.thumbnails_dir.resolve()
        target = (root / f"set_{int(set_id)}").resolve()
    except Exception:
        return False
    if target.parent != root or root not in target.parents:
        return False
    if target.exists() and target.is_dir():
        shutil.rmtree(target, ignore_errors=True)
        return True
    return False


def get_thumbnail_storage_stats(thumbnails_dir: Path) -> dict[str, int | float]:
    """Scan `thumbnails_dir` quickly and return WebP count, byte size, and MB."""
    root = Path(thumbnails_dir)
    if not root.exists() or not root.is_dir():
        return {"file_count": 0, "total_bytes": 0, "total_mb": 0.0}

    file_count = 0
    total_bytes = 0

    def _scan_dir(d: Path) -> None:
        nonlocal file_count, total_bytes
        try:
            with os.scandir(d) as it:
                for entry in it:
                    name = entry.name
                    if name.startswith(".") or name.startswith("_pending_"):
                        continue
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            _scan_dir(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False) and name.lower().endswith(".webp"):
                            st = entry.stat(follow_symlinks=False)
                            if st.st_size > 0:
                                file_count += 1
                                total_bytes += int(st.st_size)
                    except OSError:
                        continue
        except OSError:
            return

    _scan_dir(root)
    return {
        "file_count": file_count,
        "total_bytes": total_bytes,
        "total_mb": round(total_bytes / (1024 * 1024), 2),
    }


def _save_pil_as_webp(
    img: Image.Image,
    out_path: Path,
    *,
    max_side: int = THUMB_MAX_SIDE,
    quality: int = THUMB_WEBP_QUALITY,
) -> bool:
    try:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        norm = ImageOps.exif_transpose(img)
        if getattr(norm, "n_frames", 1) > 1:
            norm.seek(0)
        if norm.mode not in ("RGB", "RGBA"):
            norm = norm.convert("RGBA" if "A" in norm.getbands() else "RGB")
        norm.thumbnail((max_side, max_side), Image.Resampling.LANCZOS)

        fd, tmp_name = tempfile.mkstemp(
            dir=str(out_path.parent),
            prefix=f".{out_path.stem}_",
            suffix=".webp",
        )
        os.close(fd)
        tmp_path = Path(tmp_name)
        try:
            norm.save(tmp_path, format="WEBP", quality=quality, method=4)
            if tmp_path.exists() and tmp_path.stat().st_size > 0:
                tmp_path.replace(out_path)
                return True
        finally:
            tmp_path.unlink(missing_ok=True)
    except Exception:
        pass
    return False


def create_webp_thumbnail_from_bytes(
    raw_bytes: bytes,
    out_path: Path,
    *,
    max_side: int = THUMB_MAX_SIDE,
    quality: int = THUMB_WEBP_QUALITY,
) -> bool:
    """Decode raw image bytes (JPEG/PNG/WebP/GIF) and write a resized, compressed WebP thumbnail."""
    if not raw_bytes:
        return False
    try:
        with Image.open(io.BytesIO(raw_bytes)) as img:
            return _save_pil_as_webp(img, out_path, max_side=max_side, quality=quality)
    except Exception:
        return False


def create_webp_thumbnail_from_image(
    image_path: Path,
    out_path: Path,
    *,
    max_side: int = THUMB_MAX_SIDE,
    quality: int = THUMB_WEBP_QUALITY,
) -> bool:
    """Create a resized, compressed WebP thumbnail from an image file on disk."""
    if not image_path.exists() or not image_path.is_file():
        return False
    try:
        with Image.open(image_path) as img:
            return _save_pil_as_webp(img, out_path, max_side=max_side, quality=quality)
    except Exception:
        return False


def extract_video_frame_webp(
    video_path: Path,
    out_path: Path,
    *,
    max_side: int = THUMB_MAX_SIDE,
    quality: int = THUMB_WEBP_QUALITY,
) -> bool:
    """Extract a frame around ~1s (fallback 0s if shorter) via fast pre-input ffmpeg seek and compress as WebP."""
    ffmpeg = find_ffmpeg_exe()
    if not ffmpeg or not video_path.exists() or not video_path.is_file():
        return False

    out_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_png_name = tempfile.mkstemp(
        dir=str(out_path.parent),
        prefix=f".{out_path.stem}_frame_",
        suffix=".png",
    )
    os.close(fd)
    tmp_png = Path(tmp_png_name)
    try:
        for seek in ("00:00:01", "00:00:00"):
            tmp_png.unlink(missing_ok=True)
            try:
                res = subprocess.run(
                    [
                        ffmpeg,
                        "-nostdin",
                        "-loglevel",
                        "error",
                        "-y",
                        "-ss",
                        seek,
                        "-i",
                        str(video_path),
                        "-an",
                        "-vframes",
                        "1",
                        "-vf",
                        f"scale='min({max_side * 2},iw)':-2",
                        str(tmp_png),
                    ],
                    capture_output=True,
                    timeout=15,
                    check=False,
                )
                if res.returncode == 0 and tmp_png.exists() and tmp_png.stat().st_size > 0:
                    if create_webp_thumbnail_from_image(
                        tmp_png, out_path, max_side=max_side, quality=quality
                    ):
                        return True
            except Exception:
                continue
    finally:
        tmp_png.unlink(missing_ok=True)
    return False


def _evenly_spaced_indices(total: int, cap: int) -> list[int]:
    """Select `cap` evenly spaced unique indices across `[0, total - 1]`, including endpoints when cap >= 2."""
    if cap <= 0 or cap >= total:
        return list(range(total))
    if cap == 1:
        return [0]
    return [round(i * (total - 1) / (cap - 1)) for i in range(cap)]


def _iter_adjacent_fallback_indices(center_idx: int, total: int, attempted: set[int]):
    """Yield un-attempted candidate indices radiating outward from `center_idx`."""
    for dist in range(1, total):
        right = center_idx + dist
        left = center_idx - dist
        if right < total and right not in attempted:
            yield right
        if left >= 0 and left not in attempted:
            yield left
        if right >= total and left < 0:
            break


def generate_bundle_media_thumbnails(
    bundle_dir: Path,
    out_dir: Path,
    *,
    max_side: int = THUMB_MAX_SIDE,
    quality: int = THUMB_WEBP_QUALITY,
    source_site: str = "",
    direct_only: bool = False,
    max_thumbs: int | None = None,
    log_notes: list[str] | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Generate compressed WebP thumbnails inside `bundle_dir` (optionally evenly sampled to `max_thumbs`)."""
    if not bundle_dir.exists() or not bundle_dir.is_dir():
        return [], 0

    candidates: list[tuple[Path, Path, str]] = []
    for p in (bundle_dir.iterdir() if direct_only else bundle_dir.rglob("*")):
        if not p.is_file():
            continue
        low_name = p.name.lower()
        if low_name.startswith(".") or low_name in SKIP_FILENAMES:
            continue
        try:
            rel = p.relative_to(bundle_dir)
        except ValueError:
            continue
        if any(part.startswith(".") for part in rel.parts):
            continue
        ext = p.suffix.lower()
        if ext in IMAGE_EXTS:
            candidates.append((rel, p, "image"))
        elif ext in VIDEO_EXTS:
            candidates.append((rel, p, "video"))

    candidates.sort(key=lambda item: _natural_sort_key(item[0]))
    if not candidates:
        return [], 0

    cap = int(max_thumbs) if (max_thumbs is not None and int(max_thumbs) > 0) else None
    total_candidates = len(candidates)
    if cap is not None and total_candidates > cap:
        selected_indices = _evenly_spaced_indices(total_candidates, cap)
        if log_notes is not None:
            log_notes.append(
                f"[Thumbs] MEGA cap active: generating {cap} evenly-spaced previews out of "
                f"{total_candidates:,} media files (all files kept in .7z)."
            )
    else:
        selected_indices = list(range(total_candidates))

    out_dir.mkdir(parents=True, exist_ok=True)
    generated: list[dict[str, Any]] = []
    skipped = 0
    seq = 0
    is_telegram = (source_site or "").strip().lower() == "telegram"
    attempted: set[int] = set(selected_indices)

    def _try_convert(cand_idx: int, out_path: Path) -> bool:
        _rel, src_path, media_type = candidates[cand_idx]
        try:
            if media_type == "image":
                return create_webp_thumbnail_from_image(
                    src_path, out_path, max_side=max_side, quality=quality
                )
            return extract_video_frame_webp(
                src_path, out_path, max_side=max_side, quality=quality
            )
        except Exception:
            return False

    for idx in selected_indices:
        next_seq = seq + 1
        out_path = out_dir / f"{next_seq:04d}.webp"
        chosen_idx = idx
        ok = _try_convert(chosen_idx, out_path)
        if ok and out_path.exists() and out_path.stat().st_size > 0:
            pass
        else:
            out_path.unlink(missing_ok=True)
            skipped += 1
            ok = False
            if cap is not None and total_candidates > cap:
                for alt_idx in _iter_adjacent_fallback_indices(idx, total_candidates, attempted):
                    attempted.add(alt_idx)
                    if _try_convert(alt_idx, out_path) and out_path.exists() and out_path.stat().st_size > 0:
                        chosen_idx = alt_idx
                        ok = True
                        break
                    out_path.unlink(missing_ok=True)
                    skipped += 1

        if ok and out_path.exists() and out_path.stat().st_size > 0:
            _rel, src_path, media_type = candidates[chosen_idx]
            seq = next_seq
            sz = int(out_path.stat().st_size)
            generated.append(
                {
                    "seq_index": seq,
                    "thumb_filename": out_path.name,
                    "temp_path": out_path,
                    "media_type": media_type,
                    "source_msg_id": _parse_telegram_msg_id(src_path.name) if is_telegram else None,
                    "filename": src_path.name,
                    "size_bytes": sz,
                }
            )
        else:
            out_path.unlink(missing_ok=True)

    return generated, skipped


def generate_bundle_thumbnail(
    bundle_dir: Path,
    out_path: Path,
    *,
    max_side: int = THUMB_MAX_SIDE,
    quality: int = THUMB_WEBP_QUALITY,
) -> bool:
    """Generate a single WebP thumbnail from a staged folder (first image, else ~1s frame of first video)."""
    if not bundle_dir.exists() or not bundle_dir.is_dir():
        return False

    images: list[tuple[Path, Path]] = []
    videos: list[tuple[Path, Path]] = []
    for p in bundle_dir.rglob("*"):
        if not p.is_file():
            continue
        low_name = p.name.lower()
        if low_name.startswith(".") or low_name in SKIP_FILENAMES:
            continue
        try:
            rel = p.relative_to(bundle_dir)
        except ValueError:
            continue
        if any(part.startswith(".") for part in rel.parts):
            continue
        ext = p.suffix.lower()
        if ext in IMAGE_EXTS:
            images.append((rel, p))
        elif ext in VIDEO_EXTS:
            videos.append((rel, p))

    images.sort(key=lambda item: _natural_sort_key(item[0]))
    videos.sort(key=lambda item: _natural_sort_key(item[0]))

    for _rel, img_path in images:
        if create_webp_thumbnail_from_image(img_path, out_path, max_side=max_side, quality=quality):
            return True

    for _rel, vid_path in videos:
        if extract_video_frame_webp(vid_path, out_path, max_side=max_side, quality=quality):
            return True

    return False
