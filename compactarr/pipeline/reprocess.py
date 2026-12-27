"""Reprocess helper: restart in-place health check on already processed files."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.config import AppConfig
from compactarr.db.models import FileStatus, MediaFile
from compactarr.libraries import LibraryRegistry
from compactarr.pipeline.events import EventBus

REPROCESSABLE_STATUSES = {
    FileStatus.SKIPPED_COMPLIANT.value,
    FileStatus.COMPLETED.value,
}


async def reprocess_media_file(
    media_id: int,
    config: AppConfig,
    registry: LibraryRegistry,
    session_factory: async_sessionmaker[AsyncSession],
    event_bus: EventBus | None = None,
) -> MediaFile | None:
    """Reset an already processed in-place file and restart its health check.

    Returns the updated media row, or ``None`` when the row is missing or is not in a
    reprocessable state. Raises ``RuntimeError`` when the file is missing on disk.
    """
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None or media.status not in REPROCESSABLE_STATUSES:
            return None

        source_path = Path(media.file_path)
        if registry.get(media.library_name) is None:
            raise RuntimeError(f"Library {media.library_name!r} no longer exists")
        exists = await asyncio.to_thread(source_path.exists)
        if not exists:
            raise RuntimeError(f"File not found on disk: {source_path}")

        stat = await asyncio.to_thread(source_path.stat)
        media.file_path = str(source_path)
        media.file_size = stat.st_size
        media.mtime_ns = stat.st_mtime_ns
        media.status = FileStatus.HEALTH_PENDING.value
        media.pending_since = None
        media.stable_since = None
        media.matched_video_profile = None
        media.projected_size_bytes = None
        media.probe_metadata_json = None
        media.content_hash = None
        media.health_retries = 0
        media.encode_retries = 0
        media.next_retry_at = None
        media.last_error = None
        media.cancelled = False
        media.bumped_at = None
        await session.commit()

    if event_bus is not None:
        await event_bus.publish("queue_updated", {"media_file_id": media_id})
    return media


async def reprocess_skipped_media_files(
    config: AppConfig,
    registry: LibraryRegistry,
    session_factory: async_sessionmaker[AsyncSession],
    event_bus: EventBus | None = None,
) -> tuple[list[MediaFile], list[dict[str, Any]]]:
    """Restart health checks for every skipped file in place."""
    async with session_factory() as session:
        media_ids = (
            await session.execute(
                select(MediaFile.id)
                .where(MediaFile.status == FileStatus.SKIPPED_COMPLIANT.value)
                .order_by(MediaFile.id.asc())
            )
        ).scalars().all()

    reprocessed: list[MediaFile] = []
    failed: list[dict[str, Any]] = []
    for media_id in media_ids:
        try:
            updated = await reprocess_media_file(
                media_id, config, registry, session_factory, event_bus
            )
        except (OSError, RuntimeError) as exc:
            failed.append({"media_file_id": media_id, "error": str(exc)})
            continue
        if updated is None:
            failed.append({"media_file_id": media_id, "error": "Item is no longer skipped"})
            continue
        reprocessed.append(updated)
    return reprocessed, failed
