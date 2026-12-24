"""Immutable, server-side File Drop inventories. One ordinary upload job per batch."""
from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from pathlib import Path
from datetime import datetime, timezone

from fastapi import HTTPException
from pydantic import BaseModel, Field


class Entry(BaseModel):
    path: str
    size: int = Field(ge=0)
    modified: int


class Selection(BaseModel):
    files: list[Entry] = Field(min_length=1)
    directories: list[str] = Field(default_factory=list)
    creator_name: str = ""
    all_tags: str = ""
    caption: str = ""


def checked_parts(name):
    parts = name.split("/")
    if (len(parts) > 256 or len(name.encode()) > 3600 or "\\" in name or "\0" in name
            or any(p in {"", ".", ".."} or len(p.encode()) > 255 for p in parts)):
        raise HTTPException(400, f"Unsupported folder or file path: {name!r}")
    return parts


def inventory_path(settings, key):
    if not re.fullmatch("[a-f0-9]{64}", key):
        raise HTTPException(404, "Invalid inventory ID.")
    return settings.base_dir / "folder_inventories" / f"{key}.json"


def read_inventory(settings, key):
    path = inventory_path(settings, key)
    if not path.is_file():
        raise HTTPException(404, "Folder inventory missing.")
    doc = json.loads(path.read_text(encoding="utf-8"))
    if doc["id"] != key or selection_id(doc["directories"], doc["files"]) != key:
        raise HTTPException(409, "Folder inventory changed. Restore the original inventory.")
    return doc


def selection_id(folders, files):
    identity = json.dumps([sorted(folders), files], sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(identity.encode()).hexdigest()


def create_inventory(settings, selection):
    files = {}
    folders = set()
    for name in selection.directories:
        parts = checked_parts(name)
        folders.update("/".join(parts[:i]) for i in range(1, len(parts) + 1))
    for file in selection.files:
        parts = checked_parts(file.path)
        if len(parts) < 2 or file.path in files:
            raise HTTPException(400, "Choose one folder with unique relative paths.")
        folders.update("/".join(parts[:i]) for i in range(1, len(parts)))
        if file.size > settings.max_bundle_mb * 1024**2:
            raise HTTPException(400, f"{file.path} exceeds the single-file bundle limit.")
        files[file.path] = {"size": file.size, "modified": file.modified}
    roots = {p.split("/")[0] for p in folders}
    if len(roots) != 1 or folders.intersection(files):
        raise HTTPException(400, "Choose a single root without file/folder conflicts.")

    # Reselection in a different order or without retyping tags finds the original plan.
    key = selection_id(folders, files)
    path = inventory_path(settings, key)
    if path.exists():
        return read_inventory(settings, key)

    target = settings.max_batch_mb * 1024**2
    batches = []
    for name in sorted(files, key=lambda p: (p.rsplit("/", 1)[0], p)):
        size = files[name]["size"]
        if not batches or batches[-1]["bytes"] + size > target:
            batches.append({"bytes": 0, "paths": []})
        batch = batches[-1]
        batch["paths"].append(name)
        batch["bytes"] += size
    doc = {"id": key, "created_at": datetime.now(timezone.utc).isoformat(),
           "root": roots.pop(), "directories": sorted(folders), "files": files,
           "batches": batches, "metadata": selection.model_dump(exclude={"files", "directories"})}
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, encoding="utf-8", delete=False) as tmp:
        try:
            json.dump(doc, tmp, ensure_ascii=False, indent=2)
            tmp.flush()
            os.fsync(tmp.fileno())
            os.link(tmp.name, path)
        except FileExistsError:
            return read_inventory(settings, key)
        finally:
            Path(tmp.name).unlink(missing_ok=True)
    return doc


def batch_id(key, index):
    return hashlib.sha256(f"bulk:{key}:{index}".encode()).hexdigest()[:16]


def can_overlap(job):
    # 7-Zip has finished and disposable staging has been cleared at this point.
    return job["status"] == "running" and job["progress"].get("stage") in {
        "uploading", "uploaded_volume", "flood_wait"
    }


def jobs_for(db, key):
    with db.connect() as conn:
        rows = conn.execute("""
            SELECT id, status, json_extract(params_json, '$.bulk_index') AS idx,
                   json_extract(progress_json, '$.stage') AS stage
            FROM jobs WHERE site_key='upload' AND json_extract(params_json, '$.bulk_id')=?
        """, (key,))
        return {row["idx"]: {"id": row["id"], "status": row["status"],
                             "progress": {"stage": row["stage"]}} for row in rows}


def batch_manifest(doc, index):
    batch = doc["batches"][index]
    return {"bulk_id": doc["id"], "bulk_index": index, "upload_mode": "telegram",
            "bundle_name": f'{doc["root"]} ({index+1}/{len(doc["batches"])})',
            "file_count": len(batch["paths"]), "total_bytes": batch["bytes"],
            "expected": {name: doc["files"][name]["size"] for name in batch["paths"]},
            **doc["metadata"]}
