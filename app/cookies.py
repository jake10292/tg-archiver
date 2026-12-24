"""Netscape cookies.txt & JSON cookie parsing, validation, and temp export utilities."""

from __future__ import annotations

import json
import os
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator


@dataclass
class CookieEntry:
    domain: str
    flag: bool
    path: str
    secure: bool
    expires: int
    name: str
    value: str


@dataclass
class CookieParseResult:
    format: str
    entries: list[CookieEntry] = field(default_factory=list)
    domains: list[str] = field(default_factory=list)
    expired_count: int = 0
    valid_count: int = 0
    earliest_expiry: int | None = None
    latest_expiry: int | None = None
    valid: bool = False
    warnings: list[str] = field(default_factory=list)

    def to_metadata(self, required_names: set[str] | None = None) -> dict[str, Any]:
        names = {e.name for e in self.entries}
        missing = sorted(required_names - names) if required_names else []
        return {
            "format": self.format,
            "count": len(self.entries),
            "valid_count": self.valid_count,
            "expired_count": self.expired_count,
            "domains": self.domains[:15],
            "earliest_expiry": self.earliest_expiry,
            "latest_expiry": self.latest_expiry,
            "valid": self.valid and not missing,
            "present_names": sorted(names & required_names) if required_names else [],
            "missing_names": missing,
            "warnings": self.warnings,
        }


def parse_cookies(raw_text: str, now_ts: int | None = None) -> CookieParseResult:
    """Parse either Netscape cookies.txt or JSON cookie array/object."""
    text = (raw_text or "").strip()
    if not text:
        return CookieParseResult(format="", valid=False, warnings=["No cookies provided."])

    now = int(now_ts if now_ts is not None else time.time())
    entries: list[CookieEntry] = []
    fmt = "netscape"

    if text.startswith("[") or text.startswith("{"):
        fmt = "json"
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            return CookieParseResult(
                format="json", valid=False, warnings=[f"Invalid JSON cookies: {exc}"]
            )
        if isinstance(parsed, dict):
            # Support {name: value} dict or {"cookies": [...]} wrapper
            if isinstance(parsed.get("cookies"), list):
                parsed = parsed["cookies"]
            else:
                parsed = [{"name": k, "value": str(v), "domain": ""} for k, v in parsed.items()]
        if not isinstance(parsed, list):
            return CookieParseResult(
                format="json", valid=False, warnings=["JSON cookies must be an array or object."]
            )
        for item in parsed:
            if not isinstance(item, dict) or not item.get("name"):
                continue
            exp_raw = item.get("expirationDate") or item.get("expires") or item.get("expiry") or 0
            try:
                expires = int(float(exp_raw))
            except (TypeError, ValueError):
                expires = 0
            entries.append(
                CookieEntry(
                    domain=str(item.get("domain") or ""),
                    flag=bool(item.get("domain", "").startswith(".")),
                    path=str(item.get("path") or "/"),
                    secure=bool(item.get("secure", True)),
                    expires=expires,
                    name=str(item["name"]),
                    value=str(item.get("value") or ""),
                )
            )
    else:
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            if stripped.startswith("#") and not stripped.startswith("#HttpOnly_"):
                continue
            if stripped.startswith("#HttpOnly_"):
                stripped = stripped[len("#HttpOnly_") :]
            parts = stripped.split("\t")
            if len(parts) < 7:
                parts = stripped.split()
            if len(parts) < 7:
                continue
            domain, flag_s, path, secure_s, exp_s, name, value = parts[:7]
            try:
                expires = int(float(exp_s))
            except ValueError:
                expires = 0
            entries.append(
                CookieEntry(
                    domain=domain,
                    flag=flag_s.upper() == "TRUE",
                    path=path or "/",
                    secure=secure_s.upper() == "TRUE",
                    expires=expires,
                    name=name,
                    value=value,
                )
            )

    if not entries:
        return CookieParseResult(
            format=fmt,
            valid=False,
            warnings=["No valid cookie entries could be parsed."],
        )

    domains = sorted({e.domain for e in entries if e.domain})
    expirations = [e.expires for e in entries if e.expires > 0]
    expired_count = sum(1 for e in entries if e.expires > 0 and e.expires < now)
    valid_count = len(entries) - expired_count
    warnings: list[str] = []
    if expired_count > 0:
        warnings.append(f"{expired_count} cookie(s) appear expired.")

    return CookieParseResult(
        format=fmt,
        entries=entries,
        domains=domains,
        expired_count=expired_count,
        valid_count=valid_count,
        earliest_expiry=min(expirations) if expirations else None,
        latest_expiry=max(expirations) if expirations else None,
        valid=valid_count > 0,
        warnings=warnings,
    )


def render_netscape_cookies(entries: list[CookieEntry]) -> str:
    """Serialize parsed CookieEntry objects into standard Netscape cookies.txt text."""
    lines = ["# Netscape HTTP Cookie File", ""]
    for e in entries:
        domain = e.domain or ".example.com"
        flag = "TRUE" if (e.flag or domain.startswith(".")) else "FALSE"
        secure = "TRUE" if e.secure else "FALSE"
        lines.append(f"{domain}\t{flag}\t{e.path or '/'}\t{secure}\t{e.expires}\t{e.name}\t{e.value}")
    return "\n".join(lines) + "\n"


def cookies_to_dict(raw_text: str) -> dict[str, str]:
    """Return {name: value} mapping for httpx requests."""
    parsed = parse_cookies(raw_text)
    return {e.name: e.value for e in parsed.entries}


@contextmanager
def temporary_netscape_cookie_file(raw_text: str) -> Iterator[Path | None]:
    """Write cookies to a private temporary Netscape file and unlink it on exit."""
    if not (raw_text or "").strip():
        yield None
        return

    parsed = parse_cookies(raw_text)
    if not parsed.entries:
        yield None
        return

    content = (
        raw_text
        if parsed.format == "netscape"
        else render_netscape_cookies(parsed.entries)
    )
    fd, tmp_path_str = tempfile.mkstemp(prefix="tg_archiver_cookies_", suffix=".txt")
    tmp_path = Path(tmp_path_str)
    try:
        os.chmod(tmp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
        yield tmp_path
    finally:
        tmp_path.unlink(missing_ok=True)
