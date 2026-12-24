"""Resumable File Drop sessions. The files on disk are the offset journal."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Callable

from fastapi import HTTPException, Request

from app.config import Settings
from app.disk_reservations import DiskReservation

CHUNK_BYTES = 8 * 1024**2
IDLE_SECONDS = 30 * 60


class UploadSession:
    def __init__(self, settings: Settings, directory: Path, reader: Callable[[Path], float]):
        self.directory = directory
        self.manifest = json.loads((directory / ".manifest.json").read_text(encoding="utf-8"))
        self.files = directory / "files"
        self.claim = DiskReservation(settings, reader)
        self.offsets = {p.relative_to(self.files).as_posix(): p.stat().st_size
                        for p in self.files.rglob("*") if p.is_file()}
        self.received = sum(self.offsets.values())
        self.busy = False

    def reserve(self, next_bytes: int = 0) -> None:
        declared = self.manifest["total_bytes"]
        if declared and self.received + next_bytes > declared:
            raise HTTPException(409, "Chunk exceeds declared upload size.")
        self.claim.resize(max(next_bytes, declared - self.received), idle_timeout=IDLE_SECONDS)

    def status(self) -> dict:
        # A reselected file may share a name, size and timestamp with a different
        # file. Let the browser verify the saved prefix before it appends bytes.
        hashes = {}
        for name, size in self.offsets.items():
            hashes[name] = []
            with (self.files / name).open("rb") as stream:
                while block := stream.read(CHUNK_BYTES):
                    hashes[name].append(hashlib.sha256(block).hexdigest())
                if stream.tell() != size:
                    raise HTTPException(409, "Upload changed during verification.")
        return {"offsets": self.offsets.copy(), "hashes": hashes,
                "chunk_size_bytes": CHUNK_BYTES, "received_bytes": self.received}

    async def append(self, path: Path, offset: int, request: Request) -> dict:
        name = path.as_posix()
        target = (self.files / path).resolve()
        if self.files.resolve() not in target.parents:
            raise HTTPException(400, "Invalid relative path.")
        size = self.offsets.get(name, 0)
        if offset > size:
            raise HTTPException(409, "Upload chunk would leave a gap.")
        if name not in self.offsets and len(self.offsets) >= self.manifest["file_count"]:
            raise HTTPException(409, "Too many files for this upload.")
        self.reserve()
        target.parent.mkdir(parents=True, exist_ok=True)
        written = 0
        with target.open("r+b" if name in self.offsets else "xb", buffering=0) as stream:
            self.offsets[name] = size
            stream.seek(offset)
            async for chunk in request.stream():
                if not chunk:
                    continue
                if "expected" in self.manifest and stream.tell() + len(chunk) > self.manifest["expected"][name]:
                    raise HTTPException(409, "Chunk exceeds selected file size.")
                # An acknowledgement can be lost after part or all of a chunk.
                overlap = min(len(chunk), size - stream.tell())
                if overlap and stream.read(overlap) != chunk[:overlap]:
                    raise HTTPException(409, "Chunk differs from existing upload.")
                tail = chunk[overlap:]
                if tail:
                    self.reserve(len(tail))
                    count = stream.write(tail)
                    self.received += count
                    size += count
                    self.offsets[name] = size
                    self.claim.consume(count)
                    if count != len(tail):
                        raise HTTPException(507, "Short write. Resume from the saved offset.")
                written += len(chunk)
        return {"written": written, "relpath": name, "offset": size}
