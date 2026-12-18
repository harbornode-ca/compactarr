"""FastAPI application entrypoint for Compactarr."""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from fastapi import FastAPI

from compactarr import __version__
from compactarr.api.routes import router as api_router
from compactarr.api.ui_routes import ui_router
from compactarr.config import AppConfig, load_config, startup_validate
from compactarr.db.session import (
    create_db_engine,
    create_session_factory,
    init_db,
    validate_db_path,
)
from compactarr.pipeline.events import EventBus
from compactarr.pipeline.scheduler import PipelineScheduler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)


def _default_config_path() -> Path:
    env_val = os.environ.get("COMPACTARR_CONFIG")
    if env_val:
        return Path(env_val)
    cwd_cfg = Path("config.toml")
    if cwd_cfg.exists():
        return cwd_cfg
    parent_cfg = Path("../config.toml")
    if parent_cfg.exists():
        return parent_cfg
    return cwd_cfg


def create_app(
    *,
    config: AppConfig | None = None,
    config_path: Path | None = None,
    db_path: Path | str | None = None,
    start_scheduler: bool = True,
    validate_environment: bool = True,
) -> FastAPI:
    """Create and configure the FastAPI application."""
    resolved_config_path = config_path or _default_config_path()
    resolved_db_path = db_path or os.environ.get("COMPACTARR_DB", "data/compactarr.db")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app_config = config or load_config(resolved_config_path)
        if validate_environment:
            startup_validate(app_config)

        validate_db_path(resolved_db_path)
        engine = create_db_engine(resolved_db_path)
        await init_db(engine)
        session_factory = create_session_factory(engine)
        event_bus = EventBus()
        scheduler = PipelineScheduler(app_config, session_factory, event_bus)

        app.state.config = app_config
        app.state.engine = engine
        app.state.session_factory = session_factory
        app.state.event_bus = event_bus
        app.state.scheduler = scheduler

        if start_scheduler:
            scheduler.start()
        try:
            yield
        finally:
            if start_scheduler:
                await scheduler.stop()
            await engine.dispose()

    app = FastAPI(title="Compactarr", version=__version__, lifespan=lifespan)
    app.include_router(api_router)
    app.include_router(ui_router)
    return app


app = create_app()


def cli() -> None:
    """Run Compactarr locally with uvicorn."""
    host = os.environ.get("COMPACTARR_HOST")
    port_env = os.environ.get("COMPACTARR_PORT")
    cfg = load_config(_default_config_path())
    resolved_host = host or cfg.general.host
    resolved_port = int(port_env) if port_env else cfg.general.port
    if resolved_host not in {"127.0.0.1", "localhost", "::1"}:
        logging.getLogger(__name__).warning(
            "Compactarr is binding to %s:%d without authentication enabled; "
            "do not expose directly to untrusted networks.",
            resolved_host,
            resolved_port,
        )
    uvicorn.run("compactarr.main:app", host=resolved_host, port=resolved_port, reload=False)
