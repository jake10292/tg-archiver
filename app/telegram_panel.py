"""Cached media locations and job-scoped cleanup for the Telegram dashboard."""
import asyncio
import json
import shutil
import sqlite3
from datetime import datetime, timezone

from fastapi import HTTPException
from telethon.errors import FloodWaitError, FloodPremiumWaitError, RPCError

from app.telegram_fast_dl import collect_wave_media_dcs, get_session_dc_id


def dc_snapshot(db):
    with db.connect() as conn:
        rows = conn.execute("SELECT key,value,updated_at FROM app_settings WHERE key GLOB 'media_dc:*'")
        result = {"home": None, "channels": {}}
        for key, value, updated in rows:
            cid = key.split(":", 1)[1]
            if cid == "home":
                result["home"] = int(value)
            else:
                result["channels"][cid] = {**json.loads(value), "updated": updated}
    return result


def save_dcs(db, home, samples, source):
    now = datetime.now(timezone.utc).isoformat()
    rows = [(f"media_dc:{cid}", json.dumps({"ids": ids, "source": source}), now)
            for cid, ids in samples.items() if ids]
    with db.connect() as conn:
        if home:
            conn.execute("INSERT OR REPLACE INTO app_settings(key,value,updated_at) VALUES ('media_dc:home',?,?)",
                         (str(home), now))
        # A dialog's latest post should never replace a richer sample.
        conflict = "IGNORE" if source == "latest post" else "REPLACE"
        conn.executemany(f"INSERT OR {conflict} INTO app_settings(key,value,updated_at) VALUES (?,?,?)", rows)


def remember_wave(db, home, channel_id, dcs):
    try:
        save_dcs(db, home, {channel_id: sorted(dcs)}, "channel sync")
    except sqlite3.Error:
        # Optional display information must never interrupt the archive.
        pass


def cache_dirs(cfg, job_id):
    name = f"job_{job_id}"
    for root in (cfg.staging_dir, cfg.archive_dir, cfg.archive_dir / "pending_uploads"):
        path = root / name
        if not root.parent.is_symlink() and not root.is_symlink() and not path.is_symlink() and path.is_dir():
            yield path


def register_routes(app, cfg, db, worker, manager):
    scan_lock = asyncio.Lock()

    @app.post("/api/telegram/media-dcs")
    async def check_dcs(channel_ids: list[int]):
        if not 1 <= len(channel_ids) <= 10:
            raise HTTPException(400, "Choose up to ten channels per request.")
        with db.connect() as conn:
            known = {row[0] for row in conn.execute(
                "SELECT channel_id FROM telegram_dialogs UNION SELECT channel_id FROM telegram_channels")}
        if not set(channel_ids) <= known:
            raise HTTPException(400, "Refresh the Telegram channel list first.")
        if scan_lock.locked():
            raise HTTPException(409, "Another DC check is running.")
        samples = {}
        async with scan_lock:
            try:
                async with manager.acquire() as client:
                    home = get_session_dc_id(client)
                    for cid in dict.fromkeys(channel_ids):
                        try:
                            messages = await asyncio.wait_for(client.get_messages(cid, limit=20), 12)
                            samples[cid] = collect_wave_media_dcs(messages)
                        except (FloodWaitError, FloodPremiumWaitError) as exc:
                            save_dcs(db, home, samples, "recent posts")
                            raise HTTPException(429, f"Telegram requested a wait of {exc.seconds}s.") from exc
                        except TimeoutError as exc:
                            save_dcs(db, home, samples, "recent posts")
                            raise HTTPException(504, "Telegram DC check timed out. Try again later.") from exc
                        except (ValueError, PermissionError, RPCError):
                            samples[cid] = []
                        await asyncio.sleep(0.65)
            except HTTPException:
                raise
            except Exception as exc:
                raise HTTPException(503, "Could not check Telegram media locations.") from exc
            save_dcs(db, home, samples, "recent posts")
        return {"dc": dc_snapshot(db), "unavailable": sum(not ids for ids in samples.values())}

    @app.get("/api/telegram/cancelled-cache")
    async def cancelled_cache():
        active = set(worker.get_lane_status()["active_job_ids"])

        def inspect():
            with db.connect() as conn:
                ids = [row[0] for row in conn.execute(
                    "SELECT id FROM jobs WHERE site_key='telegram' AND status='cancelled' ORDER BY id DESC")]
            items = []
            for jid in ids:
                if jid in active:
                    continue
                dirs = list(cache_dirs(cfg, jid))
                if dirs:
                    size = sum(p.stat().st_size for d in dirs for p in d.rglob("*")
                               if not p.is_symlink() and p.is_file())
                    items.append({"id": jid, "name": db.get_job(jid)["display_name"], "bytes": size})
            return items
        try:
            return await asyncio.to_thread(inspect)
        except OSError as exc:
            raise HTTPException(409, "Temporary files changed. Check again.") from exc

    @app.delete("/api/telegram/cancelled-cache/{job_id}")
    async def clear_cache(job_id: int):
        # No await between checking eligibility and deletion. Retry runs on this loop too.
        job = db.get_job(job_id)
        if not job or job["site_key"] != "telegram" or job["status"] != "cancelled":
            raise HTTPException(409, "Only cancelled Telegram jobs can be cleared.")
        if job_id in worker.get_lane_status()["active_job_ids"]:
            raise HTTPException(409, "The job is still stopping. Try again shortly.")
        try:
            for directory in cache_dirs(cfg, job_id):
                shutil.rmtree(directory)
        except OSError as exc:
            raise HTTPException(409, "Some temporary files could not be removed. Check again.") from exc
        return {"cleared": True}
