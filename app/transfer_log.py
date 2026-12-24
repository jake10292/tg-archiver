"""Worker-owned JSON lines, with task-local attribution for Telethon RPC warnings."""
import json
import logging
import os
import re
from contextvars import ContextVar
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

rpc_context = ContextVar("rpc_context", default=None)
events = logging.getLogger("app.transfer_events")
events.setLevel(logging.INFO)
events.propagate = False
telethon = logging.getLogger("telethon")


def record(event, **fields):
    events.info(event, extra={"fields": fields})


class TransferLog(RotatingFileHandler):
    def __init__(self, settings, max_bytes=8 * 1024 * 1024, backups=4):
        path = Path(settings.base_dir) / "logs" / "tg_transfer.log"
        self.secrets = [
            value for name, value in vars(settings).items()
            if isinstance(value, str) and value and re.search("password|secret|key|cookie|hash|webhook|proxy", name)
        ]
        super().__init__(path, maxBytes=max_bytes, backupCount=backups, encoding="utf-8", delay=True)

    def _open(self):
        path = Path(self.baseFilename)
        path.parent.mkdir(mode=0o700, exist_ok=True)
        return open(path, "a", encoding="utf-8", opener=lambda p, flags: os.open(p, flags, 0o600))

    def attach(self):
        events.addHandler(self)
        telethon.addHandler(self)

    def close(self):
        events.removeHandler(self)
        telethon.removeHandler(self)
        super().close()

    def handleError(self, record):
        # Never dump the original (possibly sensitive) record to stderr on ENOSPC.
        if not getattr(self, "_reported", False):
            self._reported = True
            logging.getLogger(__name__).warning("Cannot write Telegram transfer log. Check space and permissions.")

    def redact(self, value):
        if not isinstance(value, str):
            return value
        for secret in self.secrets:
            value = value.replace(secret, "[redacted]")
        value = re.sub(r"(?i)\b(?:https?|tg|socks5)://\S+", "[url]", value)
        return re.sub(r"(?i)\b(password|token|cookie|authorization|api_key|pass_code)\s*[:=]\s*[^\n]+",
                      r"\1=[redacted]", value)[:16384]

    def format(self, entry):
        if entry.name == events.name:
            fields = dict(entry.fields, event=entry.msg)
        else:
            # Connection tasks can outlive the download which opened the socket.
            context = rpc_context.get() if entry.name == "telethon.client.users" else None
            fields = dict(context or {}, event="telethon", logger=entry.name,
                          level=entry.levelname, message=entry.getMessage())
        fields["timestamp"] = datetime.fromtimestamp(entry.created, timezone.utc).isoformat()
        return json.dumps({k: self.redact(v) for k, v in fields.items()}, ensure_ascii=False)

    def emit(self, entry):
        if entry.name == events.name or entry.levelno >= logging.WARNING:
            super().emit(entry)
