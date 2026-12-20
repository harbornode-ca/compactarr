"""FastAPI application entrypoint for Compactarr."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import uvicorn
from fastapi import FastAPI

from compactarr import __version__
from compactarr.api.routes import router as api_router
from compactarr.api.ui_routes import ui_router
from compactarr.config import (
    AppConfig,
    ConfigValidationError,
    startup_validate,
)
from compactarr.db.session import (
    create_db_engine,
    create_session_factory,
    init_db,
    validate_db_path,
)
from compactarr.libraries import LibraryRegistry, reconcile_library_records
from compactarr.pipeline.events import EventBus
from compactarr.pipeline.scheduler import PipelineScheduler
from compactarr.settings import SettingsService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)


def create_app(
    *,
    config: AppConfig | None = None,
    db_path: Path | str | None = None,
    start_scheduler: bool = True,
    validate_environment: bool = True,
    import_legacy_path: Path | None = None,
    arr_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    """Create and configure the FastAPI application."""
    resolved_db_path = db_path or os.environ.get("COMPACTARR_DB", "data/compactarr.db")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        validate_db_path(resolved_db_path)
        engine = create_db_engine(resolved_db_path)
        await init_db(engine)
        session_factory = create_session_factory(engine)

        settings_service = SettingsService()
        if config is not None:
            app_config = config
            await settings_service.save(session_factory, app_config)
        else:
            app_config = await settings_service.load(
                session_factory, import_legacy_path=import_legacy_path
            )

        environment_error: str | None = None
        if validate_environment:
            try:
                startup_validate(app_config)
            except ConfigValidationError as exc:
                environment_error = str(exc)
                logging.getLogger(__name__).warning("Startup validation: %s", exc)

        event_bus = EventBus()
        registry = LibraryRegistry(app_config, session_factory, transport=arr_transport)
        await registry.load_cached()
        await registry.refresh()
        if registry.libraries:
            await reconcile_library_records(registry, session_factory)
        scheduler = PipelineScheduler(app_config, registry, session_factory, event_bus)

        env_host = os.environ.get("COMPACTARR_HOST")
        env_port = os.environ.get("COMPACTARR_PORT")
        app.state.config = app_config
        app.state.validate_environment = validate_environment
        app.state.bootstrap_host = env_host or app_config.general.host
        app.state.bootstrap_port = int(env_port) if env_port else app_config.general.port
        app.state.bootstrap_host_overridden = env_host is not None
        app.state.bootstrap_port_overridden = env_port is not None
        app.state.settings_revision = 0
        app.state.settings_lock = asyncio.Lock()
        app.state.db_path = str(resolved_db_path)
        app.state.settings_service = settings_service
        app.state.environment_error = environment_error
        app.state.arr_transport = arr_transport
        app.state.engine = engine
        app.state.session_factory = session_factory
        app.state.event_bus = event_bus
        app.state.library_registry = registry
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


def _saved_bind_values(db_path: str) -> tuple[str, int]:
    """Read bind values before uvicorn starts; env variables always take precedence."""
    try:
        connection = sqlite3.connect(db_path)
        try:
            row = connection.execute(
                "SELECT schema_version, data FROM settings WHERE id = 1"
            ).fetchone()
        finally:
            connection.close()
        raw = json.loads(row[1]) if row else {}
        general = raw.get("general") if isinstance(raw, dict) else {}
        general = general if isinstance(general, dict) else {}
        # An un-migrated v0.4 document had no bind fields and ran on port 8000.
        legacy_port = bool(row) and row[0] < 2
    except (OSError, sqlite3.Error, json.JSONDecodeError, TypeError):
        general = {}
        legacy_port = False
    default_port = 8000 if legacy_port else 8383
    return str(general.get("host") or "127.0.0.1"), int(general.get("port") or default_port)


def cli() -> None:
    """Run Compactarr locally using env overrides and saved bind settings."""
    db_path = os.environ.get("COMPACTARR_DB", "data/compactarr.db")
    saved_host, saved_port = _saved_bind_values(db_path)
    host = os.environ.get("COMPACTARR_HOST", saved_host)
    port = int(os.environ.get("COMPACTARR_PORT", str(saved_port)))
    if host not in {"127.0.0.1", "localhost", "::1"}:
        logging.getLogger(__name__).warning(
            "Compactarr is binding to %s:%d without authentication enabled; "
            "do not expose directly to untrusted networks.",
            host,
            port,
        )
    uvicorn.run("compactarr.main:app", host=host, port=port, reload=False)
