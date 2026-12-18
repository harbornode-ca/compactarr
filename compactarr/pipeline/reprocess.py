"""Reprocess helper: move a processed file back to ingress and restart the pipeline."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.config import AppConfig
from compactarr.db.models import FileStatus, MediaFile
from compactarr.pipeline.events import EventBus
from compactarr.pipeline.files import map_library_path, safe_replace_file

REPROCESSABLE_STATUSES = {
    FileStatus.SKIPPED_COMPLIANT.value,
    FileStatus.COMPLETED.value,
}


async def reprocess_media_file(
    media_id: int,
    config: AppConfig,
    session_factory: async_sessionmaker[AsyncSession],
    event_bus: EventBus | None = None,
) -> MediaFile | None:
    """Move a processed file from export back to import and requeue health check.

    Returns the updated media row, or ``None`` when the row is missing or is not in a
    reprocessable state.
    """
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None or media.status not in REPROCESSABLE_STATUSES:
            return None

        source_path = Path(media.file_path)
        lib = next((item for item in config.library if item.name == media.library_name), None)
        if lib is None:
            return None

        target_path = map_library_path(
            source_path,
            lib.effective_export_path,
            lib.effective_import_path,
        )
        if target_path != source_path:
            await asyncio.to_thread(safe_replace_file, source_path, target_path)

        stat = target_path.stat()
        media.file_path = str(target_path)
        media.file_size = stat.st_size
        media.mtime_ns = stat.st_mtime_ns
        media.status = FileStatus.HEALTH_PENDING.value
        media.pending_since = None
        media.stable_since = None
        media.matched_video_profile = None
        media.projected_size_bytes = None
        media.probe_metadata_json = None
        media.health_retries = 0
        media.encode_retries = 0
        media.next_retry_at = None
        media.last_error = None
        media.bumped_at = None
        await session.commit()

    if event_bus is not None:
        await event_bus.publish("queue_updated", {"media_file_id": media_id})
    return media


async def reprocess_skipped_media_files(
    config: AppConfig,
    session_factory: async_sessionmaker[AsyncSession],
    event_bus: EventBus | None = None,
) -> tuple[list[MediaFile], list[dict[str, Any]]]:
    """Move every skipped file from export back to import and requeue health check.

    Returns ``(reprocessed, failed)`` where ``failed`` entries identify a media id and error.
    """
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
            updated = await reprocess_media_file(media_id, config, session_factory, event_bus)
        except (OSError, RuntimeError) as exc:
            failed.append({"media_file_id": media_id, "error": str(exc)})
            continue
        if updated is None:
            failed.append(
                {"media_file_id": media_id, "error": "Item is no longer skipped"}
            )
            continue
        reprocessed.append(updated)
    return reprocessed, failed
