"""Retryable Sonarr/Radarr rescan notifications after file replacement."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.arr import ArrClient, ArrError
from compactarr.config import AppConfig
from compactarr.db.models import MediaFile
from compactarr.libraries import LibraryRegistry, map_local_to_remote
from compactarr.pipeline.events import EventBus

logger = logging.getLogger(__name__)


def _next_retry_delay(attempts: int) -> timedelta:
    seconds = min(60 * (2 ** min(max(attempts - 1, 0), 9)), 6 * 3600)
    return timedelta(seconds=seconds)


async def process_due_arr_refreshes(
    config: AppConfig,
    registry: LibraryRegistry,
    session_factory: async_sessionmaker[AsyncSession],
    event_bus: EventBus | None = None,
    *,
    limit: int = 20,
) -> int:
    """Ask Sonarr/Radarr to rescan files that were replaced since the last attempt."""
    now = datetime.now(UTC)
    processed = 0
    async with session_factory() as session:
        rows = (
            await session.execute(
                select(MediaFile)
                .where(
                    MediaFile.arr_refresh_pending.is_(True),
                    or_(
                        MediaFile.arr_refresh_next_at.is_(None),
                        MediaFile.arr_refresh_next_at <= now,
                    ),
                )
                .order_by(MediaFile.id.asc())
                .limit(limit)
            )
        ).scalars().all()
        items = [(row.id, row.library_name, row.file_path) for row in rows]

    for media_id, library_name, file_path in items:
        lib = registry.get(library_name)
        error: str | None = None
        if lib is None:
            error = f"Library {library_name!r} no longer exists"
        else:
            instance = config.get_arr_instance(lib.kind, lib.instance_name)
            if instance is None:
                error = f"{lib.kind} instance {lib.instance_name!r} no longer exists"
            else:
                remote_path = map_local_to_remote(
                    lib.local_root,
                    lib.remote_root,
                    instance.path_mappings,
                    Path(file_path),
                )
                client = ArrClient.from_config(lib.kind, instance, transport=registry.transport)
                try:
                    await client.rescan_file(remote_path)
                except ArrError as exc:
                    error = str(exc)
                except (OSError, RuntimeError, ValueError) as exc:
                    error = f"Unexpected arr refresh failure: {exc}"

        async with session_factory() as session:
            media = await session.get(MediaFile, media_id)
            if media is None:
                continue
            if error is None:
                media.arr_refresh_pending = False
                media.arr_refresh_attempts = 0
                media.arr_refresh_next_at = None
                media.arr_refresh_error = None
            else:
                media.arr_refresh_attempts += 1
                media.arr_refresh_error = error
                media.arr_refresh_next_at = datetime.now(UTC) + _next_retry_delay(
                    media.arr_refresh_attempts
                )
                logger.warning(
                    "Failed to notify %s/%s about %s (attempt %d): %s",
                    lib.kind if lib else "arr",
                    lib.instance_name if lib else library_name,
                    file_path,
                    media.arr_refresh_attempts,
                    error,
                )
            await session.commit()
        processed += 1

    if processed and event_bus is not None:
        await event_bus.publish("arr_refresh_processed", {"processed": processed})
    return processed
