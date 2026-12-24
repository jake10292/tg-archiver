"""Private dashboard reading list. No archive sets, upload sessions or jobs."""
from __future__ import annotations

import asyncio
import csv
import json
import sqlite3
from collections.abc import Awaitable, Callable
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import Response
from pydantic import BaseModel, FailFast, Field, TypeAdapter, ValidationError
from starlette.concurrency import run_in_threadpool

from app.config import Settings
from app.db import Database
from app.disk_reservations import DiskReservation
from app.job_control import DiskSpaceGuardTriggered
from app.reading_ai import MAX_AI_BYTES, convert
from app.reading_catalog import JOIN, LATEST, CatalogError, ReadingCatalog
from app.reading_import import (
    MAX_BACKUP_BYTES, MAX_LIST_BYTES, MAX_ROWS, ReadingEntry, Status, merge_entry, preview, title_key,
)

_BATCH = TypeAdapter(Annotated[list[ReadingEntry], FailFast(), Field(min_length=1, max_length=MAX_ROWS)])
_FIELDS = ", ".join(ReadingEntry.model_fields)
_INSERT = f"INSERT INTO reading_titles (title_key, {_FIELDS}) VALUES (:title_key, " + ", ".join(
    f":{key}" for key in ReadingEntry.model_fields
) + ")"
_UPDATE = "UPDATE reading_titles SET title_key=:title_key, " + ", ".join(
    f"{key}=:{key}" for key in ReadingEntry.model_fields
) + ", revision=revision+1, updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=:id AND revision=:revision"
_SORT = {
    "recent": "updated_at DESC, id DESC", "title": "title_key",
    "chapter": "chapter DESC, title_key", "rating": "rating DESC, title_key",
    "last_read": "last_read DESC, updated_at DESC, id DESC",
    "unread": f"{LATEST} - chapter DESC, title_key",
}


class SeriesSearch(BaseModel):
    query: str = Field(min_length=1, max_length=512, pattern=r"\S")


class SeriesChange(BaseModel):
    action: Literal["refresh", "pin", "off"]
    series_id: int | None = Field(default=None, gt=0, lt=2**63)


def _init(db: Database):
    with db.connect() as con:
        con.execute("""
            CREATE TABLE IF NOT EXISTS reading_titles (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title_key TEXT UNIQUE NOT NULL,
                title TEXT NOT NULL,
                status TEXT NOT NULL CHECK (status IN ('reading','waiting','read','on_hold','dropped')),
                chapter REAL NOT NULL CHECK (chapter >= 0),
                latest REAL CHECK (latest >= chapter),
                rating REAL CHECK (rating BETWEEN 0 AND 10),
                last_read TEXT,
                author TEXT NOT NULL,
                tags TEXT NOT NULL,
                aliases TEXT NOT NULL,
                notes TEXT NOT NULL,
                url TEXT NOT NULL,
                revision INTEGER NOT NULL DEFAULT 1,
                updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
            )
        """)


def _changed(con, cursor, entry_id):
    if not cursor.rowcount:
        if not con.execute("SELECT 1 FROM reading_titles WHERE id=?", (entry_id,)).fetchone():
            raise HTTPException(404, "Title no longer exists.")
        raise HTTPException(409, "This title changed in another tab. Refresh and try again.")


def _save(db, item, entry_id=None, revision=None):
    fields = item.model_dump(mode="json")
    fields.update(title_key=title_key(item.title), id=entry_id, revision=revision)
    with db.connect() as con:
        try:
            if entry_id is None:
                entry_id = con.execute(_INSERT, fields).lastrowid
            else:
                _changed(con, con.execute(_UPDATE, fields), entry_id)
        except sqlite3.IntegrityError as exc:
            raise HTTPException(409, "This title is already in your list.") from exc
        return dict(con.execute("SELECT * FROM reading_titles WHERE id=?", (entry_id,)).fetchone())


def _preview(db, data, kind):
    result = preview(data, kind)
    with db.connect() as con:
        keys = {row[0] for row in con.execute("SELECT title_key FROM reading_titles")}
    result["matches"] = [i for i, item in enumerate(result["items"]) if title_key(item["title"]) in keys]
    result["existing"] = len(result["matches"])
    return result


def _import(db, data, merge):
    try:
        items = _BATCH.validate_json(data)
    except ValidationError as exc:
        raise HTTPException(422, "Invalid entries. Preview the file again.") from exc
    added = updated = 0
    with db.connect() as con:
        con.execute("BEGIN IMMEDIATE")
        for entry in items:
            fields = entry.model_dump(mode="json")
            key = title_key(entry.title)
            row = con.execute("SELECT * FROM reading_titles WHERE title_key=?", (key,)).fetchone()
            if not row:
                con.execute(_INSERT, dict(fields, title_key=key))
                added += 1
            elif merge:
                merged = merge_entry(dict(row), fields)
                if merged != dict(row):
                    con.execute(_UPDATE, merged)
                    updated += 1
    return dict(added=added, updated=updated, unchanged=len(items) - added - updated)


async def _read(request: Request, limit: int) -> bytes:
    message = f"File exceeds {limit // 1024} KiB."
    if int(request.headers.get("content-length", 0)) > limit:
        raise HTTPException(413, message)
    data = bytearray()
    async for chunk in request.stream():
        if len(data) + len(chunk) > limit:
            raise HTTPException(413, message)
        data.extend(chunk)
    return bytes(data)


def create_reading_router(
    settings: Settings, db: Database,
    on_low_disk: Callable[[DiskSpaceGuardTriggered], Awaitable[None]],
) -> APIRouter:
    _init(db)
    catalog = ReadingCatalog(db, settings, on_low_disk)
    router = APIRouter(prefix="/api/reading", tags=["Reading tracker"], lifespan=catalog.lifespan)
    import_lock = asyncio.Lock()

    async def guard():
        try:
            with DiskReservation(settings) as claim:
                claim.resize(256 * 1024)
                yield claim
        except DiskSpaceGuardTriggered as exc:
            if exc.free_gb < exc.min_free_gb:
                await on_low_disk(exc)
            raise HTTPException(507, str(exc)) from exc

    @router.put("/series/daily", dependencies=[Depends(guard)])
    async def daily(enabled: bool):
        await run_in_threadpool(catalog.configure, enabled)
        catalog.wake.set()
        return {"daily": enabled}

    @router.post("/series/search")
    async def find_series(body: SeriesSearch):
        try:
            return {"items": await catalog.source.search(body.query)}
        except CatalogError as exc:
            raise HTTPException(503, str(exc)) from None

    @router.post("/series/{entry_id}", dependencies=[Depends(guard)])
    async def check_series(entry_id: int, body: SeriesChange):
        if (body.action == "pin") != (body.series_id is not None):
            raise HTTPException(422, "Supply a series ID only when choosing a match.")
        await catalog.check(entry_id, pin=body.series_id, off=body.action == "off")
        return {"ok": True}

    @router.get("")
    def listing(q: str = Query("", max_length=256), status: Status | None = None,
                publication: Literal["Ongoing", "Completed", "Hiatus", "Cancelled", "Unknown", "review"] | None = None,
                sort: str = "recent", page: int = Query(1, ge=1, le=1_000_000),
                size: int = Query(40, ge=1, le=100), behind: bool = False):
        if sort not in _SORT:
            raise HTTPException(422, "Unknown sort order.")
        conditions, args = [], []
        if q.strip():
            conditions.append("instr(fold(title||' '||aliases||' '||author||' '||tags||' '||notes), ?)>0")
            args.append(title_key(q))
        if behind:
            conditions.append(f"chapter < {LATEST}")
        if publication == "review":
            conditions.append("s.issue IS NOT NULL")
        elif publication:
            conditions.append("coalesce(s.publication,'Unknown')=?")
            args.append(publication)
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        with db.connect() as con:
            con.create_function("fold", 1, title_key)
            con.execute("BEGIN")
            counts = dict(con.execute(
                f"SELECT status, count(*) FROM {JOIN}" + where + " GROUP BY status", args
            ))
            total = sum(counts.values())
            if status:
                total = counts.get(status, 0)
                where += (" AND " if where else " WHERE ") + "status=?"
                args.append(status)
            page = min(page, max(1, (total + size - 1) // size))
            rows = con.execute(
                f"SELECT t.* FROM {JOIN}{where} ORDER BY {_SORT[sort]} LIMIT ? OFFSET ?",
                [*args, size, (page - 1) * size],
            )
            items = [dict(row) for row in rows]
            ids = [item["id"] for item in items]
            placeholders = ",".join("?" for _ in ids)
            series = {row["entry_id"]: dict(row) for row in con.execute(
                f"SELECT * FROM reading_series WHERE entry_id IN ({placeholders})", ids
            )}
            covers = dict(con.execute(
                f"SELECT entry_id,cover_url FROM reading_covers WHERE entry_id IN ({placeholders})", ids
            ))
            pending = settings.reading_auto_covers and any(
                key not in covers and series.get(key, {}).get("mode") != "off" for key in ids
            )
            return dict(items=items, counts=counts, total=total, page=page, size=size,
                        covers=covers, covers_pending=pending,
                        series=series, daily=catalog.enabled(con), ai_provider=settings.ai_provider)

    @router.post("", status_code=201, dependencies=[Depends(guard)])
    async def create(item: ReadingEntry):
        result = await run_in_threadpool(_save, db, item)
        catalog.wake.set()
        return result

    @router.put("/{entry_id}", dependencies=[Depends(guard)])
    async def update(entry_id: int, revision: int, item: ReadingEntry):
        result = await run_in_threadpool(_save, db, item, entry_id, revision)
        catalog.wake.set()
        return result

    @router.delete("/{entry_id}")
    def delete(entry_id: int, revision: int):
        with db.connect() as con:
            cursor = con.execute("DELETE FROM reading_titles WHERE id=? AND revision=?", (entry_id, revision))
            _changed(con, cursor, entry_id)
        return {"deleted": True}

    @router.get("/export")
    def export():
        with db.connect() as con:
            rows = con.execute(f"SELECT {_FIELDS} FROM reading_titles ORDER BY title_key")
            entries = [dict(row) for row in rows]
        return Response(
            json.dumps(entries, ensure_ascii=False), media_type="application/json",
            headers={"Content-Disposition": 'attachment; filename="reading-list.json"', "Cache-Control": "no-store"},
        )

    @router.post("/preview", dependencies=[Depends(guard)])
    async def inspect_file(request: Request, format: Literal["csv", "tsv", "txt", "json", "tmb", "ai"]):
        async with import_lock:
            if format == "ai":
                if request.headers.get("X-Reading-AI") != "preview":
                    raise HTTPException(400, "Confirm AI preview before sending this file.")
                data = await convert(settings, await _read(request, MAX_AI_BYTES))
                format = "json"
            else:
                data = await _read(request, MAX_BACKUP_BYTES if format == "tmb" else MAX_LIST_BYTES)
            try:
                return await run_in_threadpool(_preview, db, data, format)
            except (UnicodeError, csv.Error, RecursionError) as exc:
                raise HTTPException(422, "Malformed file. Use a UTF-8 list or Tachimanga backup.") from exc
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc

    @router.post("/import")
    async def commit(request: Request, merge: bool = False, claim: DiskReservation = Depends(guard)):
        async with import_lock:
            data = await _read(request, MAX_LIST_BYTES)
            claim.resize(1024**2 + 4 * len(data))
            result = await run_in_threadpool(_import, db, data, merge)
            catalog.wake.set()
            return result

    return router
