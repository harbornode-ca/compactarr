"""Recursive library folder scanner."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.config import AppConfig
from compactarr.db.models import FileStatus, MediaFile
from compactarr.pipeline.events import EventBus

logger = logging.getLogger(__name__)

VIDEO_EXTENSIONS = {".mkv", ".mp4", ".avi", ".mov", ".m4v", ".ts", ".wmv", ".webm"}
IN_FLIGHT_STATUSES = {
    FileStatus.FILE_PENDING.value,
    FileStatus.HEALTH_PENDING.value,
    FileStatus.HEALTH_CHECKING.value,
    FileStatus.ENCODE_PENDING.value,
    FileStatus.ENCODING.value,
}


def _is_excluded(path: Path, exclude_dirs: list[Path]) -> bool:
    resolved = path.resolve()
    for ex in exclude_dirs:
        try:
            resolved.relative_to(ex.resolve())
            return True
        except ValueError:
            continue
    return False


def _discover_files(
    library_path: Path, exclude_dirs: list[Path] | None = None
) -> list[tuple[Path, int, int]]:
    """Synchronously walk a library directory for video files, excluding nested temp/export dirs."""
    found: list[tuple[Path, int, int]] = []
    if not library_path.exists():
        return found
    excludes = exclude_dirs or []
    for entry in library_path.rglob("*"):
        if not entry.is_file():
            continue
        if excludes and _is_excluded(entry, excludes):
            continue
        if entry.name.endswith(".compactarr_tmp"):
            continue
        if entry.suffix.lower() not in VIDEO_EXTENSIONS:
            continue
        try:
            stat = entry.stat()
        except OSError:
            continue
        found.append((entry, stat.st_size, stat.st_mtime_ns))
    return found


async def scan_libraries(
    config: AppConfig,
    session_factory: async_sessionmaker[AsyncSession],
    event_bus: EventBus | None = None,
) -> int:
    """Scan all configured libraries, enqueue new/changed files, and prune deleted ones."""
    added_or_requeued = 0
    now = datetime.now(UTC)

    for lib in config.library:
        import_root = lib.effective_import_path
        export_root = lib.effective_export_path
        excludes = [config.general.encode_dir]
        if export_root != import_root:
            excludes.append(export_root)

        discovered = await asyncio.to_thread(_discover_files, import_root, excludes)
        discovered_paths = {str(p) for p, _, _ in discovered}

        async with session_factory() as session:
            existing_rows = (
                await session.execute(
                    select(MediaFile).where(MediaFile.library_name == lib.name)
                )
            ).scalars().all()
            by_path = {row.file_path: row for row in existing_rows}

            # Prune files that no longer exist on disk (excluding active in-flight & completed exports)
            for row in existing_rows:
                if row.file_path in discovered_paths:
                    continue
                if row.status in {
                    FileStatus.HEALTH_CHECKING.value,
                    FileStatus.ENCODING.value,
                }:
                    continue
                if not Path(row.file_path).exists():
                    await session.delete(row)

            for path, size, mtime_ns in discovered:
                path_str = str(path)
                existing = by_path.get(path_str)
                if existing is None:
                    session.add(
                        MediaFile(
                            library_name=lib.name,
                            file_path=path_str,
                            file_size=size,
                            mtime_ns=mtime_ns,
                            status=FileStatus.FILE_PENDING.value,
                            pending_since=now,
                            stable_since=now,
                        )
                    )
                    added_or_requeued += 1
                elif existing.status == FileStatus.IGNORED.value:
                    # Sticky IGNORED: do not automatically re-queue ignored files
                    continue
                elif existing.file_size != size or existing.mtime_ns != mtime_ns:
                    if existing.status in IN_FLIGHT_STATUSES:
                        continue
                    existing.file_size = size
                    existing.mtime_ns = mtime_ns
                    existing.status = FileStatus.FILE_PENDING.value
                    existing.pending_since = now
                    existing.stable_since = now
                    existing.health_retries = 0
                    existing.encode_retries = 0
                    existing.next_retry_at = None
                    existing.last_error = None
                    existing.bumped_at = None
                    added_or_requeued += 1

            await session.commit()

    if event_bus is not None:
        await event_bus.publish(
            "scan_completed", {"added_or_requeued": added_or_requeued}
        )
    logger.info("Library scan complete: %d file(s) queued", added_or_requeued)
    return added_or_requeued
