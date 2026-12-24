"""Generate a private configuration using only Python's standard library."""
from getpass import getpass
import os
from pathlib import Path
import secrets

from app.passwords import hash_password_scrypt


def initialize(root: Path, password: str) -> None:
    if len(password) < 12:
        raise ValueError("Choose a dashboard password of at least 12 characters.")
    values = {name: secrets.token_urlsafe(32) for name in
              ("SESSION_SECRET", "APP_ENCRYPTION_KEY", "ZIP_PASSWORD")}
    values["DASHBOARD_PASSWORD_HASH"] = hash_password_scrypt(password)
    template = (root / ".env.example").read_text(encoding="utf-8")
    for name, value in values.items():
        template = template.replace(f"{name}=\n", f"{name}='{value}'\n")
    fd = os.open(root / ".env", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as file:
        file.write(template)


if __name__ == "__main__":
    root = Path(__file__).resolve().parent.parent
    if (root / ".env").exists():
        raise SystemExit("Existing .env left untouched.")
    password = getpass("New dashboard password (12+ characters): ")
    if password != getpass("Confirm password: "):
        raise SystemExit("Passwords did not match.")
    try:
        initialize(root, password)
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    print("Created .env for admin. Back it up privately before archiving.")
