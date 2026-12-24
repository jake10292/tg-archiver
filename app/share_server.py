"""Lightweight public-only share server exposing ONLY /m/{short_id} routes."""

from __future__ import annotations

from functools import cache

import uvicorn
from fastapi import FastAPI

from app.config import Settings, load_settings
from app.db import Database
from app.share_routes import create_share_router


def create_share_app(
    settings: Settings | None = None,
    db: Database | None = None,
) -> FastAPI:
    """Construct the isolated public share FastAPI application (zero /api/* or admin routes)."""
    cfg = settings or load_settings()
    database = db or Database(cfg.db_path)
    database.init_schema()

    share_app = FastAPI(
        title="tg_archiver Public Media Share",
        version="3.5.0",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    share_app.include_router(create_share_router(cfg, database))
    return share_app


@cache
def __getattr__(name: str) -> FastAPI:
    """Only initialize the default database when ASGI requests the app."""
    if name == "app":
        return create_share_app()
    raise AttributeError(name)


def main() -> None:
    cfg = load_settings()
    uvicorn.run(
        "app.share_server:app",
        host=cfg.share_host,
        port=cfg.share_port,
        reload=False,
        log_level="info",
    )


if __name__ == "__main__":
    main()
