"""Read the Tachimanga library in a short-lived, resource-limited interpreter.

No extraction to disk. Never load extensions, preferences or the app's settings.
"""
import io
import json
import resource
import sqlite3
import sys
import zipfile
from contextlib import closing
from datetime import datetime, timezone


def member(data, name, limit):
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        info = archive.getinfo(name)
        if info.file_size > limit or info.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
            raise ValueError("Unsupported member")
        with archive.open(info) as stream:
            return stream.read(limit + 1)


def library(db):
    db.execute("PRAGMA trusted_schema=OFF")
    db.execute("PRAGMA query_only=ON")
    db.execute("PRAGMA temp_store=MEMORY")
    db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 4 * 1024**2)
    db.setlimit(sqlite3.SQLITE_LIMIT_ATTACHED, 0)
    tables = {name for name, in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND sql LIKE 'CREATE TABLE%'"
    )}
    if not {"Manga", "Chapter"} <= tables:
        raise ValueError("Missing library")
    categories = {}
    if {"Category", "CategoryManga"} <= tables:
        for key, name in db.execute("""
            SELECT cm.manga, c.name FROM CategoryManga cm JOIN Category c ON c.id=cm.category
            WHERE c.is_delete=0 ORDER BY cm.id
        """):
            categories.setdefault(key, []).append(name)
    # Scan Chapter once. Publication status is unrelated to a reader's status.
    progress = {}
    for key, highest, count, latest, last in db.execute("""
        SELECT manga, max(CASE WHEN read=1 THEN chapter_number END),
               sum(read=1), max(chapter_number), max(last_read_at)
        FROM Chapter WHERE manga IN (SELECT id FROM Manga WHERE in_library=1)
        GROUP BY manga
    """):
        chapter = highest if highest and highest > 0 else count or 0
        date = datetime.fromtimestamp(last, timezone.utc).date().isoformat() if last and last > 0 else None
        progress[key] = (chapter, latest if latest and latest >= chapter and latest > 0 else None, date)
    for key, title, url, author, genre, memo in db.execute("""
        SELECT id,title,real_url,author,genre,memo FROM Manga WHERE in_library=1 ORDER BY id
    """):
        chapter, latest, date = progress.get(key, (0, None, None))
        yield dict(title=title, chapter=chapter, latest=latest, last_read=date,
                   categories=categories.get(key, []), author=author, tags=genre,
                   notes=memo, url=url if url and url.startswith(("https://", "http://")) else "")


if __name__ == "__main__":
    resource.setrlimit(resource.RLIMIT_AS, (1024**3, 1024**3))
    resource.setrlimit(resource.RLIMIT_CPU, (15, 15))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0))
    contents = member(sys.stdin.buffer.read(), "contents.zip", 96 * 1024**2)
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.deserialize(member(contents, "tachimanga.db", 256 * 1024**2))
        size = 0
        for row in library(conn):
            line = json.dumps(row, ensure_ascii=False, allow_nan=False).encode()
            size += len(line) + 1
            if size > 16 * 1024**2:
                raise ValueError("Library too large")
            sys.stdout.buffer.write(line + b"\n")
