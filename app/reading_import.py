"""Reading-list data model and adapters. All imports use the manual editor's validation."""
from __future__ import annotations

import csv
import io
import json
import re
import subprocess
import sys
import unicodedata
from datetime import date
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

Status = Literal["waiting", "reading", "read", "on_hold", "dropped"]
MAX_ROWS = 10_000
MAX_LIST_BYTES = 16 * 1024**2
MAX_BACKUP_BYTES = 64 * 1024**2


def title_key(title: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", title).casefold().split())


class ReadingEntry(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid", allow_inf_nan=False)
    title: str = Field(min_length=1, max_length=512)
    status: Status = "waiting"
    chapter: float = Field(default=0, ge=0, le=10_000_000)
    latest: float | None = Field(default=None, gt=0, le=10_000_000)
    rating: float | None = Field(default=None, ge=0, le=10)
    last_read: date | None = None
    author: str = Field(default="", max_length=512)
    tags: str = Field(default="", max_length=4096)
    aliases: str = Field(default="", max_length=8192)
    notes: str = Field(default="", max_length=8192)
    url: str = Field(default="", max_length=2048)

    @field_validator("url")
    @classmethod
    def web_link(cls, value):
        if value:
            parsed = urlsplit(value)
            if (parsed.scheme not in ("http", "https") or not parsed.hostname
                    or parsed.username is not None or "\\" in value
                    or any(ord(c) < 32 for c in value)):
                raise ValueError("Use an HTTP or HTTPS link without credentials")
        return value

    @model_validator(mode="after")
    def check_entry(self):
        if self.latest is not None and self.chapter > self.latest:
            raise ValueError("Latest chapter is below your progress")
        if any("\x00" in v for v in vars(self).values() if isinstance(v, str)):
            raise ValueError("Unexpected null character")
        return self


def merge_entry(current: dict, incoming: dict) -> dict:
    """Fill blanks and take the furthest progress, preserving deliberate shelf choices."""
    result = current.copy()
    for field in ("author", "tags", "aliases", "notes", "url", "rating"):
        if result[field] in (None, ""):
            result[field] = incoming[field]
    result["chapter"] = max(current["chapter"], incoming["chapter"])
    latest = max(current["latest"] or 0, incoming["latest"] or 0)
    result["latest"] = latest if latest and latest >= result["chapter"] else None
    result["last_read"] = max(current["last_read"] or "", incoming["last_read"] or "") or None
    if current["status"] == "waiting" and incoming["chapter"] > current["chapter"]:
        result["status"] = "reading"
    return result


STATUS_NAMES = {
    "reading": "reading", "current": "reading", "re-reading": "reading", "rereading": "reading",
    "plan to read": "waiting", "waiting to read": "waiting", "planning": "waiting",
    "waiting": "waiting", "planned": "waiting", "to read": "waiting", "unread": "waiting",
    "read": "read", "finished": "read", "completed": "read", "complete": "read",
    "dropped": "dropped", "drop": "dropped", "paused": "on_hold", "on hold": "on_hold",
}


def _rows(data: bytes, kind: str):
    if kind == "tmb":
        try:
            proc = subprocess.run(
                [sys.executable, "-I", "-B", str(Path(__file__).with_name("reading_tmb.py"))],
                input=data, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env={},
                check=True, timeout=25,
            )
        except subprocess.SubprocessError as exc:
            raise ValueError("Unreadable or unsupported Tachimanga backup, or backup exceeds limits.") from exc
        for line in proc.stdout.splitlines():
            yield json.loads(line)
        return
    text = data.decode("utf-8-sig")
    if kind in ("csv", "tsv"):
        yield from csv.DictReader(io.StringIO(text, newline=""), delimiter="," if kind == "csv" else "\t",
                                  strict=True)
    elif kind == "txt":
        for line in io.StringIO(text):
            if line.strip():
                yield {"title": line}
    elif kind == "json":
        items = json.loads(text)
        if isinstance(items, dict):
            items = items.get("items")
        if not isinstance(items, list):
            raise ValueError("Use a JSON array of titles or entries.")
        for item in items:
            yield {"title": item} if isinstance(item, str) else item
    else:
        raise ValueError("Choose a TMB, CSV, TSV, JSON or TXT file.")


def _normalize(row: dict, kind: str) -> tuple[dict, bool]:
    if not isinstance(row, dict) or None in row:
        raise ValueError("Expected one record with matching columns")
    values = {re.sub(r"[ -]+", "_", key.strip().lower()): val for key, val in row.items()}

    def get(*keys, default=""):
        for key in keys:
            val = values.get(key)
            if isinstance(val, str):
                val = val.strip()
            if val not in (None, ""):
                return val
        return default

    chapter = get("chapter", "chapters_read", "read", "progress", "last_chapter_read", default=0)
    status = get("status", "type")
    if kind == "tmb":
        for category in values["categories"]:
            if category.strip().casefold() in STATUS_NAMES:
                status = category
                break
    last_read = get("last_read", default=None)
    invalid_date = False
    if last_read:
        try:
            last_read = date.fromisoformat(str(last_read))
        except ValueError:
            invalid_date = last_read not in ("0000:00:00", "0000-00-00")
            last_read = None
    if status:
        status = STATUS_NAMES.get(str(status).casefold().replace("_", " "))
        if not status:
            raise ValueError("Unknown reading status")
    else:
        status = "reading" if float(chapter) > 0 or last_read else "waiting"
    entry = ReadingEntry(
        title=get("title", "name"), status=status, chapter=chapter,
        latest=get("latest", "total", "total_chapters", default=None),
        rating=get("rating", "score", default=None), last_read=last_read,
        author=get("author"), tags=get("tags", "genre"), aliases=get("aliases", "synonyms"),
        notes=get("notes", "memo"), url=get("url", "link", "mal", "anilist", "mangaupdates"),
    )
    return entry.model_dump(mode="json"), invalid_date


def preview(data: bytes, kind: str) -> dict:
    unique = {}
    skipped = duplicates = invalid_dates = 0
    errors = []
    for number, row in enumerate(_rows(data, kind), start=1):
        if number > MAX_ROWS:
            raise ValueError(f"Import up to {MAX_ROWS:,} entries at a time.")
        try:
            item, invalid_date = _normalize(row, kind)
            invalid_dates += invalid_date
        except (TypeError, ValueError, AttributeError, OverflowError) as exc:
            skipped += 1
            if len(errors) < 5:
                message = "Invalid entry"
                if isinstance(exc, ValidationError):
                    first = exc.errors()[0]
                    message = " ".join([*map(str, first["loc"]), first["msg"]])
                elif isinstance(exc, ValueError) and str(exc) == "Unknown reading status":
                    message = str(exc)
                errors.append(f"Record {number} · {message}")
            continue
        key = title_key(item["title"])
        if key in unique:
            duplicates += 1
            item = merge_entry(unique[key], item)
        unique[key] = item
    if not unique:
        raise ValueError(errors[0] if errors else "No library titles found.")
    items = list(unique.values())
    if len(json.dumps(items, ensure_ascii=False).encode()) > MAX_LIST_BYTES:
        raise ValueError("The converted list exceeds 16 MiB. Split the list into smaller files.")
    return dict(items=items, skipped=skipped, errors=errors, duplicates=duplicates, invalid_dates=invalid_dates)
