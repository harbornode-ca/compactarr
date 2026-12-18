"""Async SQLite engine and session helpers."""

from __future__ import annotations

from pathlib import Path

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from compactarr.db.models import Base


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
