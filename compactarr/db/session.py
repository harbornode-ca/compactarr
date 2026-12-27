"""Async SQLite engine and session helpers."""

from __future__ import annotations

import os
import stat
import tempfile
from pathlib import Path

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from compactarr.config import ConfigValidationError
from compactarr.db.models import Base


def _db_path_error(path: Path, parent: Path, detail: str) -> str:
    uid = os.getuid()
    gid = os.getgid()
    parent_details = str(parent)
    try:
        parent_stat = parent.stat()
        parent_details = (
            f"{parent} owner={parent_stat.st_uid}:{parent_stat.st_gid} "
            f"mode={stat.S_IMODE(parent_stat.st_mode):04o}"
        )
    except OSError:
        pass
    return (
        f"Database path is not readable/writable ({path}, uid={uid}, gid={gid}, "
        f"parent {parent_details}): {detail}. Ensure the /data volume is mounted and "
        "owned by the runtime user (set PUID/PGID in Docker or make ./data writable)."
    )


def validate_db_path(db_path: Path | str) -> None:
    """Verify the configured SQLite path can be created/opened by this process."""
    if str(db_path) == ":memory:":
        return

    path = Path(db_path)
    parent = path.parent
    try:
        parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise ConfigValidationError(
            _db_path_error(path, parent, f"cannot create database directory: {exc}")
        ) from exc

    try:
        if not parent.exists() or not parent.is_dir():
            raise ConfigValidationError(
                _db_path_error(path, parent, "database directory is not a directory")
            )
        with tempfile.NamedTemporaryFile(
            dir=parent, prefix=".compactarr_db_", delete=True
        ) as probe:
            probe.write(b"ok")
            probe.flush()
        if path.exists():
            if not path.is_file():
                raise ConfigValidationError(
                    _db_path_error(path, parent, "database path is not a regular file")
                )
            with path.open("r+b"):
                pass
    except ConfigValidationError:
        raise
    except OSError as exc:
        raise ConfigValidationError(_db_path_error(path, parent, str(exc))) from exc


def create_db_engine(db_path: Path | str) -> AsyncEngine:
    """Create an async SQLite engine with WAL mode and foreign keys enabled."""
    if str(db_path) != ":memory:":
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        url = f"sqlite+aiosqlite:///{db_path}"
    else:
        url = "sqlite+aiosqlite:///:memory:"

    engine = create_async_engine(url, echo=False, future=True)

    @event.listens_for(engine.sync_engine, "connect")
    def _set_sqlite_pragma(dbapi_connection, _connection_record) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL;")
        cursor.execute("PRAGMA foreign_keys=ON;")
        cursor.execute("PRAGMA synchronous=NORMAL;")
        cursor.close()

    return engine


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Create an async session factory."""
    return async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


async def init_db(engine: AsyncEngine) -> None:
    """Create database tables if they do not exist and apply lightweight column migrations."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

        # Lightweight v0.2 column migrations for existing SQLite databases
        media_cols = {
            row[1]
            for row in (await conn.execute(text("PRAGMA table_info(media_files)"))).all()
        }
        if "projected_size_bytes" not in media_cols:
            await conn.execute(
                text("ALTER TABLE media_files ADD COLUMN projected_size_bytes BIGINT")
            )

        # v0.3.1 stability gate: existing queued files re-enter the pending state
        if "pending_since" not in media_cols:
            await conn.execute(text("ALTER TABLE media_files ADD COLUMN pending_since DATETIME"))
            await conn.execute(text("ALTER TABLE media_files ADD COLUMN stable_since DATETIME"))
            await conn.execute(
                text(
                    "UPDATE media_files SET status = 'file_pending', "
                    "pending_since = CURRENT_TIMESTAMP, stable_since = CURRENT_TIMESTAMP "
                    "WHERE status = 'health_pending'"
                )
            )

        if "bumped_at" not in media_cols:
            await conn.execute(text("ALTER TABLE media_files ADD COLUMN bumped_at DATETIME"))

        if "content_hash" not in media_cols:
            await conn.execute(text("ALTER TABLE media_files ADD COLUMN content_hash VARCHAR(64)"))
        if "arr_refresh_pending" not in media_cols:
            await conn.execute(
                text("ALTER TABLE media_files ADD COLUMN arr_refresh_pending BOOLEAN DEFAULT 0")
            )
        if "arr_refresh_attempts" not in media_cols:
            await conn.execute(
                text("ALTER TABLE media_files ADD COLUMN arr_refresh_attempts INTEGER DEFAULT 0")
            )
        if "arr_refresh_next_at" not in media_cols:
            await conn.execute(
                text("ALTER TABLE media_files ADD COLUMN arr_refresh_next_at DATETIME")
            )
        if "arr_refresh_error" not in media_cols:
            await conn.execute(text("ALTER TABLE media_files ADD COLUMN arr_refresh_error TEXT"))

        if "cancelled" not in media_cols:
            await conn.execute(
                text("ALTER TABLE media_files ADD COLUMN cancelled BOOLEAN DEFAULT 0")
            )
            # Backfill items cancelled before the column existed.
            await conn.execute(
                text(
                    "UPDATE media_files SET cancelled = 1 "
                    "WHERE last_error = 'Cancelled by user' "
                    "AND status IN ('health_failed', 'encode_failed')"
                )
            )

        hist_cols = {
            row[1]
            for row in (await conn.execute(text("PRAGMA table_info(encode_history)"))).all()
        }
        if "outcome" not in hist_cols:
            await conn.execute(
                text(
                    "ALTER TABLE encode_history ADD COLUMN outcome VARCHAR(32) DEFAULT 'encoded' NOT NULL"
                )
            )
