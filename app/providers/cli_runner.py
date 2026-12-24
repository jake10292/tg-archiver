"""Shared async subprocess runners for gallery-dl, yt-dlp, and direct httpx downloads."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any, Awaitable, Callable

import httpx

from app.cookies import temporary_netscape_cookie_file
from app.config import Settings
from app.disk_reservations import DiskReservation
from app.job_control import JobControlError


def _venv_bin(tool_name: str) -> str:
    candidate = Path(sys.executable).parent / tool_name
    if candidate.exists():
        return str(candidate)
    return tool_name


async def run_cli_downloader(
    cmd: list[str],
    *,
    cwd: Path,
    log_cb: Callable[[str], Awaitable[None]],
    check_control: Callable[[], Awaitable[None]] | None = None,
    env_extra: dict[str, str] | None = None,
    activity_cb: Callable[..., None] | None = None,
) -> int:
    """Stream stdout/stderr from gallery-dl or yt-dlp asynchronously."""
    env = os.environ.copy()
    if env_extra:
        env.update(env_extra)

    if check_control:
        await check_control()
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(cwd),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
        env=env,
    )
    try:
        assert proc.stdout is not None
        while True:
            if check_control:
                await check_control()
            try:
                raw_line = await asyncio.wait_for(proc.stdout.readline(), timeout=2.0)
            except asyncio.TimeoutError:
                if proc.returncode is not None:
                    break
                continue
            if not raw_line:
                break
            line = raw_line.decode("utf-8", errors="replace").rstrip()
            if line:
                if activity_cb is not None:
                    try:
                        activity_cb(delta_bytes=0, phase="downloading", file_name=line[:80])
                    except JobControlError:
                        raise
                    except Exception:
                        pass
                await log_cb(line)
        return await proc.wait()
    except BaseException:
        if proc.returncode is None:
            try:
                proc.terminate()
                await asyncio.wait_for(proc.communicate(), timeout=5.0)
            except asyncio.TimeoutError:
                if proc.returncode is None:
                    proc.kill()
                await proc.communicate()
            except ProcessLookupError:
                await proc.wait()
        raise


async def run_gallery_dl(
    *,
    urls: list[str],
    dest_dir: Path,
    cookies_raw: str = "",
    extra_args: list[str] | None = None,
    config_dict: dict[str, Any] | None = None,
    log_cb: Callable[[str], Awaitable[None]],
    check_control: Callable[[], Awaitable[None]] | None = None,
    activity_cb: Callable[..., None] | None = None,
) -> int:
    """Invoke gallery-dl in `dest_dir` with optional temporary Netscape cookies & config JSON."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    exe = _venv_bin("gallery-dl")

    cfg_path: Path | None = None
    try:
        with temporary_netscape_cookie_file(cookies_raw) as cookie_file:
            cmd = [exe, "--directory", str(dest_dir)]
            if cookie_file is not None:
                cmd.extend(["--cookies", str(cookie_file)])
            if config_dict:
                cfg_path = dest_dir.parent / f".gdl_cfg_{dest_dir.name}.json"
                cfg_path.write_text(json.dumps(config_dict), encoding="utf-8")
                cmd.extend(["--config", str(cfg_path)])
            if extra_args:
                cmd.extend(extra_args)
            cmd.extend(urls)
            return await run_cli_downloader(
                cmd, cwd=dest_dir, log_cb=log_cb, check_control=check_control, activity_cb=activity_cb
            )
    finally:
        if cfg_path:
            cfg_path.unlink(missing_ok=True)


async def run_yt_dlp(
    *,
    urls: list[str],
    dest_dir: Path,
    cookies_raw: str = "",
    extra_args: list[str] | None = None,
    log_cb: Callable[[str], Awaitable[None]],
    check_control: Callable[[], Awaitable[None]] | None = None,
    activity_cb: Callable[..., None] | None = None,
) -> int:
    """Invoke yt-dlp in `dest_dir` with optional temporary Netscape cookies."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    exe = _venv_bin("yt-dlp")

    with temporary_netscape_cookie_file(cookies_raw) as cookie_file:
        cmd = [
            exe,
            "--no-playlist" if len(urls) == 1 and "watch?" in urls[0] else "--yes-playlist",
            "-P",
            str(dest_dir),
            "-o",
            "%(title).80s_%(id)s.%(ext)s",
            "--no-overwrites",
            "--newline",
        ]
        if cookie_file is not None:
            cmd.extend(["--cookies", str(cookie_file)])
        if extra_args:
            cmd.extend(extra_args)
        cmd.extend(urls)
        return await run_cli_downloader(
            cmd, cwd=dest_dir, log_cb=log_cb, check_control=check_control, activity_cb=activity_cb
        )


async def download_direct_urls(
    *,
    urls: list[str],
    dest_dir: Path,
    headers: dict[str, str],
    cookies: dict[str, str],
    delay_sec: float = 0.5,
    log_cb: Callable[[str], Awaitable[None]],
    check_control: Callable[[], Awaitable[None]] | None = None,
    progress_cb: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    activity_cb: Callable[..., None] | None = None,
    settings: Settings | None = None,
    fallback_urls: dict[str, str] | None = None,
    stats: dict[str, int] | None = None,
    failed_urls: set[str] | None = None,
) -> int:
    """Download direct image/video URLs sequentially via httpx with fallback URLs, 404 tracking & live telemetry."""
    import time as _time

    dest_dir.mkdir(parents=True, exist_ok=True)
    saved = 0
    skipped_404 = 0
    fallback_used = 0
    total_bytes = 0
    total_urls = len(urls)
    last_emit = 0.0
    fb_map = fallback_urls or {}

    async def _try_stream(
        client: httpx.AsyncClient,
        target_url: str,
        idx: int,
    ) -> tuple[int, str, int]:
        """Return `(status_code, out_name, written_bytes)`. `status_code == 200` on success."""
        async with client.stream("GET", target_url) as resp:
            if resp.status_code >= 400:
                return resp.status_code, "", 0
            raw_name = target_url.split("?")[0].rstrip("/").split("/")[-1] or f"file_{idx:03d}"
            if "." not in raw_name:
                ct = resp.headers.get("content-type", "")
                ext = "mp4" if "mp4" in ct else ("png" if "png" in ct else ("webp" if "webp" in ct else "jpg"))
                raw_name = f"{raw_name}.{ext}"
            out_file = dest_dir / f"{idx:03d}_{raw_name[:80]}"
            written = 0
            claim = DiskReservation(settings) if settings else None
            try:
                if claim:
                    claim.resize(int(resp.headers.get("content-length") or 0))
                with out_file.open("wb") as f:
                    async for chunk in resp.aiter_bytes(chunk_size=65536):
                        if check_control:
                            await check_control()
                        if claim:
                            claim.resize(max(claim.remaining, len(chunk)))
                        f.write(chunk)
                        if claim:
                            claim.consume(len(chunk))
                        c_len = len(chunk)
                        written += c_len
                        if activity_cb is not None:
                            try:
                                activity_cb(delta_bytes=c_len, phase="downloading", file_name=out_file.name)
                            except JobControlError:
                                raise
                            except Exception:
                                pass
            except BaseException:
                out_file.unlink(missing_ok=True)
                raise
            finally:
                if claim:
                    claim.close()
            if not written:
                out_file.unlink(missing_ok=True)
                raise RuntimeError("Empty direct media response")
            return 200, out_file.name, written

    async with httpx.AsyncClient(
        headers=headers, cookies=cookies, follow_redirects=True, timeout=60.0
    ) as client:
        for idx, url in enumerate(urls, start=1):
            if check_control:
                await check_control()
            try:
                status, out_name, written = await _try_stream(client, url, idx)
                if status in {403, 404}:
                    fb_url = str(fb_map.get(url) or "").strip()
                    if fb_url and fb_url != url:
                        await log_cb(f"[HTTP {status}] {url} — retrying fallback {fb_url}")
                        status, out_name, written = await _try_stream(client, fb_url, idx)
                        if status < 400:
                            fallback_used += 1
                if status >= 400:
                    if failed_urls is not None:
                        failed_urls.add(url)
                    if status == 404:
                        skipped_404 += 1
                        await log_cb(f"[HTTP 404] Skipped deleted/missing {url}")
                    else:
                        await log_cb(f"[HTTP {status}] Skipped {url}")
                    continue
                total_bytes += written
                saved += 1
                now = _time.monotonic()
                if progress_cb is not None and (now - last_emit >= 0.5 or idx == total_urls):
                    last_emit = now
                    await progress_cb(
                        {
                            "stage": "downloading",
                            "volume_name": out_name,
                            "files_done": saved,
                            "files_total": total_urls,
                            "bytes_done": total_bytes,
                            "percent": round((idx / max(1, total_urls)) * 100.0, 1),
                        }
                    )
            except JobControlError:
                raise
            except Exception as exc:
                if failed_urls is not None:
                    failed_urls.add(url)
                await log_cb(f"[Download Error] {url}: {exc}")
            if delay_sec > 0 and idx < len(urls):
                await asyncio.sleep(delay_sec)
    if stats is not None:
        stats["saved"] = saved
        stats["skipped_404"] = skipped_404
        stats["fallback_used"] = fallback_used
    return saved
