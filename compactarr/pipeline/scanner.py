"""Directory-first library scanner with size/hash change detection."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.config import AppConfig
from compactarr.db.models import EncodeHistory, FileStatus, LibraryDirectory, MediaFile
from compactarr.libraries import LibraryRegistry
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
PROCESSED_STATUSES = {
    FileStatus.COMPLETED.value,
    FileStatus.SKIPPED_COMPLIANT.value,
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


def _is_ignored_filename(name: str) -> bool:
    return name.endswith((".compactarr_tmp", ".compactarr"))


def _discover_tree(
    library_path: Path, exclude_dirs: list[Path] | None = None
) -> tuple[list[Path], list[tuple[Path, int, int]]]:
    """Walk a library root, returning directories and video file stat tuples."""
    directories: list[Path] = []
    found: list[tuple[Path, int, int]] = []
    if not library_path.exists() or not library_path.is_dir():
        return directories, found
    excludes = exclude_dirs or []
    resolved_root = library_path.resolve()
    for current, dirnames, filenames in os.walk(library_path):
        current_path = Path(current)
        kept_dirs: list[str] = []
        for dirname in dirnames:
            candidate = current_path / dirname
            if candidate.resolve() == resolved_root:
                kept_dirs.append(dirname)
                continue
            if excludes and _is_excluded(candidate, excludes):
                continue
            kept_dirs.append(dirname)
        dirnames[:] = sorted(kept_dirs)
        directories.append(current_path)
        for filename in sorted(filenames):
            path = current_path / filename
            if _is_ignored_filename(filename):
                continue
            if path.suffix.lower() not in VIDEO_EXTENSIONS:
                continue
            if excludes and _is_excluded(path, excludes):
                continue
            try:
                stat = path.stat()
            except OSError:
                continue
            found.append((path, stat.st_size, stat.st_mtime_ns))
    return directories, found


def _sha256_file(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def _stable_hash(path: Path) -> str | None:
    """Hash a file only if its size and mtime stay unchanged during hashing."""
    try:
        before = path.stat()
    except OSError:
        return None
    try:
        digest = _sha256_file(path)
        after = path.stat()
    except OSError:
        return None
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        return None
    return digest


def _mark_pending(
    row: MediaFile,
    *,
    size: int,
    mtime_ns: int,
    now: datetime,
    clear_hash: bool = False,
) -> None:
    row.file_size = size
    row.mtime_ns = mtime_ns
    row.status = FileStatus.FILE_PENDING.value
    row.pending_since = now
    row.stable_since = now
    row.health_retries = 0
    row.encode_retries = 0
    row.next_retry_at = None
    row.last_error = None
    row.cancelled = False
    row.bumped_at = None
    row.matched_video_profile = None
    row.projected_size_bytes = None
    row.probe_metadata_json = None
    row.arr_refresh_pending = False
    row.arr_refresh_error = None
    if clear_hash:
        row.content_hash = None


async def scan_libraries(
    config: AppConfig,
    registry: LibraryRegistry,
    session_factory: async_sessionmaker[AsyncSession],
    event_bus: EventBus | None = None,
) -> int:
    """Scan all API-managed libraries and queue new or changed files."""
    added_or_requeued = 0
    now = datetime.now(UTC)

    for lib in registry.list():
        import_root = lib.local_root
        if not import_root.exists() or not import_root.is_dir():
            logger.warning("Library %s root does not exist: %s", lib.name, import_root)
            continue
        excludes = [config.general.encode_dir]
        directories, discovered = await asyncio.to_thread(_discover_tree, import_root, excludes)
        discovered_by_path = {str(p): (p, size, mtime) for p, size, mtime in discovered}
        discovered_dirs = {str(d) for d in directories}

        async with session_factory() as session:
            existing_rows = list(
                (
                    await session.execute(
                        select(MediaFile).where(MediaFile.library_name == lib.name)
                    )
                )
                .scalars()
                .all()
            )
            by_path = {row.file_path: row for row in existing_rows}

            directory_rows = list(
                (
                    await session.execute(
                        select(LibraryDirectory).where(
                            LibraryDirectory.library_name == lib.name
                        )
                    )
                )
                .scalars()
                .all()
            )
            existing_dirs = {row.path: row for row in directory_rows}
            for dir_path in directories:
                dir_str = str(dir_path)
                if dir_str in existing_dirs:
                    existing_dirs[dir_str].last_seen_at = now
                else:
                    session.add(
                        LibraryDirectory(
                            library_name=lib.name,
                            path=dir_str,
                            created_at=now,
                            last_seen_at=now,
                        )
                    )
            for dir_str, row in existing_dirs.items():
                if dir_str not in discovered_dirs:
                    await session.delete(row)

            processed_by_dir_size: dict[tuple[str, int], list[MediaFile]] = {}
            for row in existing_rows:
                if row.status in PROCESSED_STATUSES:
                    key = (os.path.dirname(row.file_path), row.file_size)
                    processed_by_dir_size.setdefault(key, []).append(row)

            matched_new_paths: set[str] = set()
            new_items: list[tuple[Path, int, int]] = []
            for path, size, mtime_ns in discovered:
                if str(path) not in by_path:
                    new_items.append((path, size, mtime_ns))

            # New files matching the size of a processed file in the same directory are
            # hashed and recognized as that file or as a duplicate processed copy.
            for path, size, mtime_ns in new_items:
                path_str = str(path)
                key = (os.path.dirname(path_str), size)
                candidates = processed_by_dir_size.get(key, [])
                if not candidates:
                    continue
                new_hash = await asyncio.to_thread(_stable_hash, path)
                if new_hash is None:
                    continue
                matched: MediaFile | None = None
                for candidate in candidates:
                    if candidate.content_hash is None and Path(candidate.file_path).exists():
                        old_hash = await asyncio.to_thread(_stable_hash, Path(candidate.file_path))
                        if old_hash is not None:
                            candidate.content_hash = old_hash
                    if candidate.content_hash == new_hash:
                        matched = candidate
                        break
                if matched is None:
                    continue
                matched_new_paths.add(path_str)
                old_path = matched.file_path
                old_exists = Path(old_path).exists()
                if not old_exists:
                    matched.file_path = path_str
                    matched.file_size = size
                    matched.mtime_ns = mtime_ns
                    matched.library_name = lib.name
                    matched.content_hash = new_hash
                    histories = (
                        await session.execute(
                            select(EncodeHistory).where(
                                EncodeHistory.media_file_id == matched.id,
                                EncodeHistory.output_path == old_path,
                            )
                        )
                    ).scalars().all()
                    for history in histories:
                        history.output_path = path_str
                    by_path[path_str] = matched
                else:
                    duplicate = MediaFile(
                        library_name=lib.name,
                        file_path=path_str,
                        file_size=size,
                        mtime_ns=mtime_ns,
                        status=FileStatus.COMPLETED.value,
                        matched_video_profile=matched.matched_video_profile,
                        projected_size_bytes=matched.projected_size_bytes,
                        probe_metadata_json=matched.probe_metadata_json,
                        content_hash=new_hash,
                        last_error="Recognized duplicate of an already processed file",
                    )
                    session.add(duplicate)
                    by_path[path_str] = duplicate

            # Prune rows whose files disappeared (except active in-flight jobs).
            for row in list(existing_rows):
                if row.file_path in discovered_by_path:
                    continue
                if row.status in {
                    FileStatus.HEALTH_CHECKING.value,
                    FileStatus.ENCODING.value,
                }:
                    continue
                if not Path(row.file_path).exists():
                    await session.delete(row)
                    by_path.pop(row.file_path, None)

            for path, size, mtime_ns in discovered:
                path_str = str(path)
                existing = by_path.get(path_str)
                if existing is None:
                    if path_str in matched_new_paths:
                        continue
                    row = MediaFile(
                        library_name=lib.name,
                        file_path=path_str,
                        file_size=size,
                        mtime_ns=mtime_ns,
                        status=FileStatus.FILE_PENDING.value,
                        pending_since=now,
                        stable_since=now,
                    )
                    session.add(row)
                    by_path[path_str] = row
                    added_or_requeued += 1
                    continue
                if existing.status == FileStatus.IGNORED.value:
                    continue
                if path_str in matched_new_paths and existing.status in PROCESSED_STATUSES:
                    continue
                if existing.file_size != size:
                    if existing.status in IN_FLIGHT_STATUSES:
                        continue
                    _mark_pending(
                        existing, size=size, mtime_ns=mtime_ns, now=now, clear_hash=True
                    )
                    added_or_requeued += 1
                    continue
                if existing.mtime_ns != mtime_ns:
                    if existing.status in IN_FLIGHT_STATUSES:
                        continue
                    if existing.status in PROCESSED_STATUSES and existing.content_hash:
                        new_hash = await asyncio.to_thread(_stable_hash, path)
                        if new_hash == existing.content_hash:
                            existing.mtime_ns = mtime_ns
                            existing.file_size = size
                            continue
                        _mark_pending(
                            existing, size=size, mtime_ns=mtime_ns, now=now, clear_hash=True
                        )
                        added_or_requeued += 1
                        continue
                    _mark_pending(
                        existing, size=size, mtime_ns=mtime_ns, now=now, clear_hash=True
                    )
                    added_or_requeued += 1

            await session.commit()

    if event_bus is not None:
        await event_bus.publish("scan_completed", {"added_or_requeued": added_or_requeued})
    logger.info("Library scan complete: %d file(s) queued", added_or_requeued)
    return added_or_requeued
