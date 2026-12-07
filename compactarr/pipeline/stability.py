"""Hold newly found or changed files in FILE_PENDING until their size and mtime stop changing."""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import UTC, datetime, timedelta

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.config import AppConfig
from compactarr.db.models import FileStatus, MediaFile

logger = logging.getLogger(__name__)


def _as_utc(value: datetime) -> datetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=UTC)


def _stat_many(paths: list[str]) -> list[tuple[int, int] | None]:
    results: list[tuple[int, int] | None] = []
    for path in paths:
        try:
            st = os.stat(path)
        except OSError:
            results.append(None)
            continue
        results.append((st.st_size, st.st_mtime_ns))
    return results


async def check_pending_files(
    config: AppConfig,
    session_factory: async_sessionmaker[AsyncSession],
    now: datetime | None = None,
) -> tuple[int, int]:
    """Promote stable pending files to HEALTH_PENDING and fail files that never settle.

    Returns (promoted, failed) counts.
    """
    now = now or datetime.now(UTC)
    window = timedelta(seconds=config.general.stability.window_seconds)
    timeout = timedelta(minutes=config.general.stability.timeout_minutes)
    promoted = 0
    failed = 0

    async with session_factory() as session:
        rows = (
            await session.execute(
                select(MediaFile).where(MediaFile.status == FileStatus.FILE_PENDING.value)
            )
        ).scalars().all()
        if not rows:
            return 0, 0

        paths = [row.file_path for row in rows]
        stats = await asyncio.to_thread(_stat_many, paths)

        for row, stat in zip(rows, stats, strict=True):
            if stat is None:
                continue
            size, mtime_ns = stat
            if row.pending_since is None:
                row.pending_since = now
            if row.stable_since is None:
                row.stable_since = now

            if (size, mtime_ns) != (row.file_size, row.mtime_ns):
                row.file_size = size
                row.mtime_ns = mtime_ns
                row.stable_since = now

            if now - _as_utc(row.stable_since) >= window:
                row.status = FileStatus.HEALTH_PENDING.value
                row.pending_since = None
                row.stable_since = None
                promoted += 1
                continue

            if now - _as_utc(row.pending_since) >= timeout:
                row.status = FileStatus.HEALTH_FAILED.value
                row.next_retry_at = None
                row.pending_since = None
                row.stable_since = None
                row.last_error = (
                    f"File kept changing for {config.general.stability.timeout_minutes:g} "
                    "minutes; it may still be copying"
                )
                failed += 1
                logger.warning("File never settled, marked failed: %s", row.file_path)

        await session.commit()

    return promoted, failed
