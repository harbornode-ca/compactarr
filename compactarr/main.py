"""FastAPI application entrypoint for Compactarr."""

from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import uvicorn
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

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
from compactarr.logs import LogService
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
            app_config = await settings_service.load(session_factory)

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
        logs_dir = Path(resolved_db_path).parent / "logs"
        log_service = LogService(logs_dir, app_config)

        app.state.config = app_config
        app.state.validate_environment = validate_environment
        app.state.bootstrap_host = os.environ.get("COMPACTARR_HOST", "127.0.0.1")
        app.state.bootstrap_port = int(os.environ.get("COMPACTARR_PORT", "8383"))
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
        app.state.log_service = log_service

        if start_scheduler:
            await log_service.start()
            scheduler.start()
        try:
            yield
        finally:
            event_bus.close()
            if start_scheduler:
                await scheduler.stop()
                await log_service.stop()
            await engine.dispose()

    app = FastAPI(title="Compactarr", version=__version__, lifespan=lifespan)
    app.mount(
        "/static",
        StaticFiles(directory=Path(__file__).resolve().parent / "static"),
        name="static",
    )
    app.include_router(api_router)
    app.include_router(ui_router)
    return app


app = create_app()


def cli() -> None:
    """Run Compactarr locally using environment-only bind settings."""
    host = os.environ.get("COMPACTARR_HOST", "127.0.0.1")
    port = int(os.environ.get("COMPACTARR_PORT", "8383"))
    if host not in {"127.0.0.1", "localhost", "::1"}:
        logging.getLogger(__name__).warning(
            "Compactarr is binding to %s:%d without authentication enabled; "
            "do not expose directly to untrusted networks.",
            host,
            port,
        )
    uvicorn.run(
        "compactarr.main:app",
        host=host,
        port=port,
        reload=False,
        timeout_graceful_shutdown=10,
    )
