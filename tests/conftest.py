"""Keep default configuration and writable application paths local to each test."""

import os
from collections.abc import Iterator
from dataclasses import fields
from pathlib import Path
from unittest.mock import patch

import pytest

from app import config


@pytest.fixture(autouse=True)
def isolated_settings(tmp_path: Path) -> Iterator[None]:
    # Restore even keys introduced by load_dotenv() in an individual test.
    with patch.object(config, "BASE_DIR", tmp_path), patch.dict(os.environ):
        for key in {field.name.upper() for field in fields(config.Settings)} | {
            "MIRROR_BACKUP_CHANNEL_ID", "PUBLIC_URL", "DATA_DIR",
        }:
            os.environ.pop(key, None)
        # Cover tests explicitly opt in with an offline MangaUpdates transport.
        os.environ["READING_AUTO_COVERS"] = "false"
        yield
