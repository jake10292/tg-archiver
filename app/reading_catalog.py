"""MangaUpdates lookups and the dashboard's independent reading-list scheduler."""
from __future__ import annotations

import asyncio
import logging
import re
import sqlite3
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import HTTPException
from starlette.concurrency import run_in_threadpool

from app.disk_reservations import DiskReservation
from app.job_control import DiskSpaceGuardTriggered
from app.reading_import import title_key

BASE = "https://api.mangaupdates.com/v1"
DAY = 86400
JOIN = "reading_titles t LEFT JOIN reading_series s ON s.entry_id=t.id"
LATEST = "nullif(max(coalesce(t.latest,0),coalesce(s.reported_chapter,0)),0)"
log = logging.getLogger(__name__)


def publication(text):
    # The API's 'completed' flag concerns translations, not publication.
    for pattern, label in (
        (r"hiatus|on hold|suspended", "Hiatus"),
        (r"cancel(?:l)?ed|discontinued|axed", "Cancelled"),
        (r"ongoing|on-going|publishing|releasing", "Ongoing"),
        (r"complete(?:d)?|finished|ended", "Completed"),
    ):
        if re.search(rf"\b(?:{pattern})\b", text, re.I):
            return label
    return "Unknown"


def _cover_url(record):
    image = record.get("image")
    urls = image.get("url") if isinstance(image, dict) else None
    if isinstance(urls, dict):
        for size in ("thumb", "original"):
            url = urls.get(size)
            if isinstance(url, str) and re.fullmatch(
                r"https://cdn\.mangaupdates\.com/image/(?:thumb/)?[\w-]+\.(?:jpe?g|webp|png)", url, re.I
            ):
                return url
    return ""


def _cover_match(row, candidates):
    matches = [c for c in candidates if title_key(c["name"]) == row["title_key"]]
    if not matches and row["aliases"]:
        aliases = {title_key(a) for a in row["aliases"].split(",") if a.strip()}
        matches = [c for c in candidates if title_key(c["name"]) in aliases]
    return matches[0] if len(matches) == 1 else {}


def _candidate(record):
    sid = record["series_id"]
    title = record["title"]
    if type(sid) is not int or not 0 < sid < 2**63 or not isinstance(title, str) or not title.strip():
        raise ValueError
    url = record.get("url") or ""
    if not re.fullmatch(r"https://(?:www\.)?mangaupdates\.com/series/[\w/-]+", url):
        url = ""
    return dict(series_id=sid, name=title[:512], url=url, cover_url=_cover_url(record),
                year=str(record.get("year") or "")[:12],
                kind=str(record.get("type") or "")[:64])


class CatalogError(Exception):
    pass


class MangaUpdates:
    """One paced client per dashboard. Only send search text or a numeric ID."""

    spacing = 2.0

    def __init__(self):
        self.gate = asyncio.Lock()
        self.next_call = 0
        self.cache = {}

    async def _request(self, path, query=None):
        key = (path, query)
        async with self.gate:
            expires, cached = self.cache.get(key, (0, None))
            if expires > time.monotonic():
                return cached
            wait = self.next_call - time.monotonic()
            if wait > self.spacing + 1:
                raise CatalogError("MangaUpdates is cooling down. Try again later.")
            if wait > 0:
                await asyncio.sleep(wait)
            self.next_call = time.monotonic() + self.spacing
            try:
                async with httpx.AsyncClient(timeout=12, headers={"User-Agent": "ReadingTracker/1.0"}) as client:
                    if query is None:
                        response = await client.get(BASE + path)
                    else:
                        response = await client.post(BASE + path, json={"search": query})
                if response.status_code == 429:
                    retry = response.headers.get("retry-after", "")
                    delay = int(retry) if retry.isdigit() and len(retry) <= 6 else 60
                    self.next_call = time.monotonic() + max(60, delay)
                    raise CatalogError("MangaUpdates rate limit reached. Try again later.")
                response.raise_for_status()
                data = response.json()
                if query is not None:
                    result = [_candidate(r["record"]) for r in data["results"][:25]]
                else:
                    result = _candidate(data)
                    if path != f"/series/{result['series_id']}":
                        raise ValueError
                    raw = str(data.get("status") or "").strip()[:500]
                    chapter = str(data.get("latest_chapter") or "").strip()
                    number = float(chapter) if re.fullmatch(r"\d{1,8}(?:\.\d+)?", chapter) else None
                    result.update(publication=publication(raw), raw_status=raw,
                                  reported_chapter=number if number and number <= 10_000_000 else None)
            except (httpx.HTTPError, ValueError, KeyError, TypeError, AttributeError) as exc:
                raise CatalogError("Could not verify the MangaUpdates record. Try again later.") from exc
            if len(self.cache) >= 128:
                self.cache.pop(next(iter(self.cache)))
            self.cache[key] = (time.monotonic() + (300 if query else 30), result)
            return result

    async def search(self, query):
        return await self._request("/series/search", query.strip())

    async def details(self, sid):
        return await self._request(f"/series/{sid}")


class ReadingCatalog:
    def __init__(self, db, settings, on_low_disk=None):
        self.db = db
        self.settings = settings
        self.on_low_disk = on_low_disk
        self.source = MangaUpdates()
        self.wake = asyncio.Event()
        with db.connect() as con:
            con.executescript("""
                CREATE TABLE IF NOT EXISTS reading_preferences (
                    id INTEGER PRIMARY KEY CHECK (id=1), daily INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS reading_series (
                    entry_id INTEGER PRIMARY KEY REFERENCES reading_titles(id) ON DELETE CASCADE,
                    series_id INTEGER, name TEXT, url TEXT, publication TEXT, raw_status TEXT,
                    reported_chapter REAL, checked_at INTEGER, retry_at INTEGER NOT NULL,
                    mode TEXT NOT NULL CHECK (mode IN ('auto','pinned','off')),
                    issue TEXT, generation INTEGER NOT NULL DEFAULT 1
                );
                CREATE TABLE IF NOT EXISTS reading_covers (
                    entry_id INTEGER PRIMARY KEY REFERENCES reading_titles(id) ON DELETE CASCADE,
                    series_id INTEGER, cover_url TEXT NOT NULL, retry_at INTEGER NOT NULL
                );
                CREATE TRIGGER IF NOT EXISTS reading_cover_rename AFTER UPDATE OF title_key ON reading_titles
                WHEN new.title_key <> old.title_key BEGIN
                    DELETE FROM reading_covers WHERE entry_id=new.id;
                END;
                CREATE TRIGGER IF NOT EXISTS reading_series_rename AFTER UPDATE OF title_key ON reading_titles
                WHEN new.title_key <> old.title_key BEGIN
                    DELETE FROM reading_series WHERE entry_id=new.id;
                END;
            """)

    def configure(self, enabled):
        with self.db.connect() as con:
            con.execute("INSERT OR REPLACE INTO reading_preferences VALUES (1,?)", (enabled,))

    @staticmethod
    def enabled(con):
        return bool(con.execute("SELECT 1 FROM reading_preferences WHERE daily=1").fetchone())

    def _due(self):
        with self.db.connect() as con:
            daily = self.enabled(con)
            if not daily and not self.settings.reading_auto_covers:
                return None
            row = con.execute(f"""
                SELECT t.id, (:daily AND coalesce(s.retry_at,0)<=:now) AS check_series
                FROM {JOIN} LEFT JOIN reading_covers c ON c.entry_id=t.id
                WHERE coalesce(s.mode,'auto') <> 'off' AND
                    ((:daily AND coalesce(s.retry_at,0)<=:now) OR
                     (:covers AND coalesce(c.retry_at,0)<=:now))
                ORDER BY check_series DESC, (check_series AND t.status='reading') DESC,
                         c.entry_id IS NULL DESC, t.updated_at DESC, t.id DESC LIMIT 1
            """, dict(now=int(time.time()), daily=daily, covers=self.settings.reading_auto_covers)).fetchone()
            return tuple(row) if row else None

    @staticmethod
    def _write_cover(con, entry_id, record):
        if record is None:
            # Retain cached artwork and back off if the provider is unavailable.
            con.execute("""INSERT INTO reading_covers(entry_id,cover_url,retry_at) VALUES (?,'',?)
                           ON CONFLICT(entry_id) DO UPDATE SET retry_at=excluded.retry_at""",
                        (entry_id, int(time.time()) + 3600))
            return
        delay = (30 if record.get("cover_url") else 7) * DAY
        # Keep a working thumbnail on temporary omissions, never across a rematch.
        con.execute("""
            INSERT INTO reading_covers(entry_id,series_id,cover_url,retry_at) VALUES (?,?,?,?)
            ON CONFLICT(entry_id) DO UPDATE SET
                series_id=excluded.series_id, retry_at=excluded.retry_at,
                cover_url=CASE WHEN excluded.series_id=reading_covers.series_id AND excluded.cover_url=''
                               THEN reading_covers.cover_url ELSE excluded.cover_url END
        """, (entry_id, record.get("series_id"), record.get("cover_url", ""), int(time.time()) + delay))

    def _store_cover(self, entry_id, before, record):
        with self.db.connect() as con:
            con.execute("BEGIN IMMEDIATE")
            current = con.execute(f"SELECT title_key,generation FROM {JOIN} WHERE t.id=?", (entry_id,)).fetchone()
            if not current or tuple(current) != (before["title_key"], before["generation"]):
                return
            self._write_cover(con, entry_id, record)

    async def cover(self, entry_id):
        row = await run_in_threadpool(self._snapshot, entry_id)
        if row["mode"] == "off":
            return
        try:
            if row["series_id"]:
                record = await self.source.details(row["series_id"])
            else:
                record = _cover_match(row, await self.source.search(row["title"]))
        except CatalogError:
            record = None
        await run_in_threadpool(self._store_cover, entry_id, row, record)

    def _snapshot(self, entry_id):
        with self.db.connect() as con:
            row = con.execute(f"SELECT t.title,t.title_key,t.aliases,s.* FROM {JOIN} WHERE t.id=?", (entry_id,)).fetchone()
            if not row:
                raise HTTPException(404, "Title no longer exists.")
            return dict(row)

    def _store(self, entry_id, before, values, automatic, artwork):
        # Never hold SQLite across a network call. Discard a late reply after a
        # rename, deletion, manual correction or disabling the scheduler.
        with self.db.connect() as con:
            con.execute("BEGIN IMMEDIATE")
            if automatic and not self.enabled(con):
                return
            current = con.execute(f"SELECT title_key,generation FROM {JOIN} WHERE t.id=?", (entry_id,)).fetchone()
            if not current or tuple(current) != (before["title_key"], before["generation"]):
                raise HTTPException(409, "Series match changed. Refresh the list and try again.")
            con.execute("""
                INSERT OR REPLACE INTO reading_series
                    (entry_id,series_id,name,url,publication,raw_status,reported_chapter,
                     checked_at,retry_at,mode,issue,generation)
                VALUES (:id,:series_id,:name,:url,:publication,:raw_status,:reported_chapter,
                        :checked_at,:retry_at,:mode,:issue,:generation)
            """, dict(values, id=entry_id, generation=(before["generation"] or 0) + 1))

            if values["mode"] == "off":
                con.execute("DELETE FROM reading_covers WHERE entry_id=?", (entry_id,))
            else:
                self._write_cover(con, entry_id, artwork)

    async def check(self, entry_id, *, pin=None, off=False, automatic=False):
        row = await run_in_threadpool(self._snapshot, entry_id)
        now = int(time.time())
        if automatic and (row["mode"] == "off" or (row["retry_at"] or 0) > now):
            return
        artwork = None
        next_row = dict.fromkeys(row)
        next_row.update(mode="auto", retry_at=now + DAY)
        if off:
            next_row.update(mode="off")
        else:
            try:
                sid = pin or row["series_id"]
                if not sid:
                    candidates = await self.source.search(row["title"])
                    artwork = _cover_match(row, candidates)
                    # Alternate titles may supply artwork, but never auto-link publication data.
                    if artwork and title_key(artwork["name"]) == row["title_key"]:
                        sid = artwork["series_id"]
                    else:
                        next_row.update(issue="Choose a match" if candidates else "No results",
                                        checked_at=now, retry_at=now + 7 * DAY)
                if sid:
                    info = await self.source.details(sid)
                    pinned = pin is not None or row["mode"] == "pinned"
                    if not pinned and title_key(info["name"]) != row["title_key"]:
                        raise CatalogError("Series title changed. Choose a match.")
                    next_row.update(info, checked_at=now, mode="pinned" if pinned else "auto")
                    if info.get("cover_url") or not artwork:
                        artwork = info
            except CatalogError as exc:
                if not automatic:
                    raise HTTPException(503, str(exc)) from None
                next_row = dict(row, issue="Check failed", retry_at=now + 3600, mode=row["mode"] or "auto")
        await run_in_threadpool(self._store, entry_id, row, next_row, automatic, artwork)

    async def _run(self):
        alerted = False
        while True:
            self.wake.clear()
            delay = 60
            try:
                due = await run_in_threadpool(self._due)
                if due is not None:
                    entry_id, check_series = due
                    with DiskReservation(self.settings) as claim:
                        claim.resize(128 * 1024)
                        alerted = False
                        if check_series:
                            await self.check(entry_id, automatic=True)
                        else:
                            await self.cover(entry_id)
                    delay = max(0, self.source.next_call - time.monotonic())
            except DiskSpaceGuardTriggered as exc:
                if self.on_low_disk and not alerted and exc.free_gb < exc.min_free_gb:
                    alerted = True
                    try:
                        await self.on_low_disk(exc)
                    except Exception:
                        log.exception("Reading catalog disk alert failed")
            except (HTTPException, sqlite3.Error):
                pass
            except Exception:
                log.exception("Reading catalog check failed")
            if delay > 0:
                try:
                    await asyncio.wait_for(self.wake.wait(), delay)
                except TimeoutError:
                    pass

    @asynccontextmanager
    async def lifespan(self, app):
        task = asyncio.create_task(self._run(), name="reading-catalog")
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
