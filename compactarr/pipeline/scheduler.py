"""Background pipeline scheduler for scanning, retries, and bounded worker pools."""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import time
from datetime import UTC, datetime

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.config import AppConfig
from compactarr.db.models import FileStatus, MediaFile
from compactarr.libraries import LibraryRegistry, reconcile_library_records
from compactarr.pipeline.arr_refresh import process_due_arr_refreshes
from compactarr.pipeline.encoder import mark_encode_failure, process_encode
from compactarr.pipeline.events import EventBus
from compactarr.pipeline.health_check import mark_health_failure, process_health_check
from compactarr.pipeline.scanner import VIDEO_EXTENSIONS, scan_libraries
from compactarr.pipeline.stability import check_pending_files

logger = logging.getLogger(__name__)

STABILITY_TICK_SECONDS = 1.0


def cleanup_orphaned_temp_files(
    config: AppConfig, registry: LibraryRegistry | None = None
) -> int:
    """Clean encode-dir leftovers and recover or remove library temp files on startup."""
    removed = 0
    encode_dir = config.general.encode_dir
    if encode_dir.exists() and encode_dir.is_dir():
        for entry in encode_dir.iterdir():
            try:
                if entry.is_dir():
                    shutil.rmtree(entry)
                else:
                    entry.unlink()
                removed += 1
            except OSError as exc:
                logger.warning("Failed to remove orphaned encode temp %s: %s", entry, exc)

    library_roots = [lib.local_root for lib in registry.list()] if registry else []
    for check_dir in {root for root in library_roots if root.exists() and root.is_dir()}:
        for tmp_file in check_dir.rglob("*.compactarr_tmp"):
            if not tmp_file.is_file():
                continue
            target_file = tmp_file.with_name(tmp_file.name.removesuffix(".compactarr_tmp"))
            target_exists = target_file.exists() and target_file.stat().st_size > 0
            has_sibling_original = any(
                p != tmp_file
                and p.suffix.lower() in VIDEO_EXTENSIONS
                and not p.name.endswith(".compactarr_tmp")
                for p in tmp_file.parent.glob(f"{target_file.stem}.*")
            )
            try:
                if target_exists or has_sibling_original:
                    tmp_file.unlink()
                    removed += 1
                elif tmp_file.stat().st_size > 0:
                    # Crash happened after old file deletion and before rename: recover copy.
                    os.replace(tmp_file, target_file)
                    removed += 1
                    logger.warning("Recovered staged output %s -> %s", tmp_file, target_file)
                else:
                    logger.error(
                        "Preserving empty orphaned temp file %s with no target or original",
                        tmp_file,
                    )
            except OSError as exc:
                logger.warning("Failed to process orphaned library temp %s: %s", tmp_file, exc)

    if removed:
        logger.info("Cleaned up %d orphaned temporary file(s)/folder(s) on startup", removed)
    return removed


class PipelineScheduler:
    """Coordinates periodic scans, retry promotion, and CPU/GPU worker slots."""

    def __init__(
        self,
        config: AppConfig,
        registry: LibraryRegistry,
        session_factory: async_sessionmaker[AsyncSession],
        event_bus: EventBus,
    ) -> None:
        self.config = config
        self.registry = registry
        self.session_factory = session_factory
        self.event_bus = event_bus
        self._stop_event = asyncio.Event()
        self._scan_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._active_jobs: set[asyncio.Task[None]] = set()
        self._active_health_tasks: dict[int, asyncio.Task[None]] = {}
        self._active_encode_tasks: dict[int, asyncio.Task[None]] = {}
        self.active_cpu_health = 0
        self.active_cpu_encodes = 0
        self.active_gpu_encodes = 0

    def reload_config(self, config: AppConfig) -> None:
        """Swap in a new validated settings snapshot for subsequent work."""
        self.config = config
        self.registry.update_config(config)

    @property
    def max_cpu_health(self) -> int:
        hw = self.config.hardware_accel
        return hw.cpu.health

    @property
    def max_cpu_encodes(self) -> int:
        hw = self.config.hardware_accel
        return hw.cpu.encodes if hw.allow_cpu.encode else 0

    @property
    def max_gpu_encodes(self) -> int:
        hw = self.config.hardware_accel
        return hw.gpu.encodes if hw.gpu_enabled else 0

    async def recover_stuck_jobs(self) -> None:
        """Clean orphaned temp files and reset in-flight states from an unclean shutdown."""
        await asyncio.to_thread(cleanup_orphaned_temp_files, self.config, self.registry)
        async with self.session_factory() as session:
            await session.execute(
                update(MediaFile)
                .where(MediaFile.status == FileStatus.HEALTH_CHECKING.value)
                .values(status=FileStatus.HEALTH_PENDING.value)
            )
            await session.execute(
                update(MediaFile)
                .where(MediaFile.status == FileStatus.ENCODING.value)
                .values(status=FileStatus.ENCODE_PENDING.value)
            )
            await session.commit()

    async def promote_due_retries(self) -> int:
        """Move failed items whose next_retry_at has passed back to pending."""
        now = datetime.now(UTC)
        promoted = 0
        async with self.session_factory() as session:
            due_health = (
                await session.execute(
                    select(MediaFile).where(
                        MediaFile.status == FileStatus.HEALTH_FAILED.value,
                        MediaFile.next_retry_at <= now,
                    )
                )
            ).scalars().all()
            for item in due_health:
                item.status = FileStatus.HEALTH_PENDING.value
                item.next_retry_at = None
                promoted += 1

            due_encode = (
                await session.execute(
                    select(MediaFile).where(
                        MediaFile.status == FileStatus.ENCODE_FAILED.value,
                        MediaFile.next_retry_at <= now,
                    )
                )
            ).scalars().all()
            for item in due_encode:
                item.status = FileStatus.ENCODE_PENDING.value
                item.next_retry_at = None
                promoted += 1

            if promoted:
                await session.commit()
        return promoted

    def start(self) -> None:
        self._tasks = [
            asyncio.create_task(self._scan_loop(), name="compactarr-scanner"),
            asyncio.create_task(self._stability_loop(), name="compactarr-stability"),
            asyncio.create_task(self._dispatch_loop(), name="compactarr-dispatcher"),
        ]

    async def stop(self) -> None:
        self._stop_event.set()
        self._scan_event.set()
        for task in self._tasks:
            task.cancel()
        for job in list(self._active_jobs):
            job.cancel()
        await asyncio.gather(*self._tasks, *self._active_jobs, return_exceptions=True)
        self._tasks.clear()
        self._active_jobs.clear()

    def trigger_scan_now(self) -> None:
        self._scan_event.set()

    async def _scan_loop(self) -> None:
        await self.recover_stuck_jobs()
        while not self._stop_event.is_set():
            try:
                await self.registry.refresh()
                await reconcile_library_records(self.registry, self.session_factory)
                await scan_libraries(
                    self.config, self.registry, self.session_factory, self.event_bus
                )
                await self.event_bus.publish(
                    "libraries_synced", {"libraries": [lib.name for lib in self.registry.list()]}
                )
            except Exception:
                logger.exception("Error during library scan")
            interval_sec = max(60, self.config.general.scan.time * 60)
            self._scan_event.clear()
            try:
                await asyncio.wait_for(self._scan_event.wait(), timeout=interval_sec)
            except TimeoutError:
                continue

    async def _stability_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await check_pending_files(self.config, self.session_factory)
            except Exception:
                logger.exception("Error in stability check")
            await asyncio.sleep(STABILITY_TICK_SECONDS)

    async def _dispatch_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.promote_due_retries()
                await process_due_arr_refreshes(
                    self.config, self.registry, self.session_factory, self.event_bus
                )
                await self._dispatch_health_checks()
                await self._dispatch_encodes()
            except Exception:
                logger.exception("Error in worker dispatch loop")
            await asyncio.sleep(1.5)

    async def _dispatch_health_checks(self) -> None:
        available = max(0, self.max_cpu_health - self.active_cpu_health)
        if available <= 0:
            return
        async with self.session_factory() as session:
            pending = (
                await session.execute(
                    select(MediaFile)
                    .where(MediaFile.status == FileStatus.HEALTH_PENDING.value)
                    .order_by(
                        MediaFile.bumped_at.is_(None).asc(),
                        MediaFile.bumped_at.desc(),
                        MediaFile.created_at.asc(),
                    )
                    .limit(available)
                )
            ).scalars().all()
            if not pending:
                return
            items = [(m.id, m.file_path, m.library_name) for m in pending]
            for m in pending:
                m.status = FileStatus.HEALTH_CHECKING.value
            await session.commit()

        for media_id, file_path, lib_name in items:
            self.active_cpu_health += 1
            task = asyncio.create_task(
                self._run_health_job(media_id, file_path, lib_name)
            )
            self._track_job(task, self._active_health_tasks, media_id)

    async def _dispatch_encodes(self) -> None:
        gpu_avail = self.max_gpu_encodes - self.active_gpu_encodes
        cpu_avail = self.max_cpu_encodes - self.active_cpu_encodes
        total_avail = max(0, gpu_avail) + max(0, cpu_avail)
        if total_avail <= 0:
            return

        async with self.session_factory() as session:
            pending = (
                await session.execute(
                    select(MediaFile)
                    .where(MediaFile.status == FileStatus.ENCODE_PENDING.value)
                    .order_by(
                        MediaFile.bumped_at.is_(None).asc(),
                        MediaFile.bumped_at.desc(),
                        MediaFile.created_at.asc(),
                    )
                    .limit(total_avail)
                )
            ).scalars().all()
            if not pending:
                return
            ids = [m.id for m in pending]
            for m in pending:
                m.status = FileStatus.ENCODING.value
            await session.commit()

        for media_id in ids:
            if self.active_gpu_encodes < self.max_gpu_encodes:
                self.active_gpu_encodes += 1
                task = asyncio.create_task(self._run_encode_job(media_id, use_gpu=True))
            else:
                self.active_cpu_encodes += 1
                task = asyncio.create_task(self._run_encode_job(media_id, use_gpu=False))
            self._track_job(task, self._active_encode_tasks, media_id)

    def _track_job(
        self,
        task: asyncio.Task[None],
        registry: dict[int, asyncio.Task[None]],
        media_id: int,
    ) -> None:
        self._active_jobs.add(task)
        registry[media_id] = task

        def _cleanup(done: asyncio.Task[None]) -> None:
            self._active_jobs.discard(done)
            if registry.get(media_id) is done:
                registry.pop(media_id, None)

        task.add_done_callback(_cleanup)

    async def cancel_job(self, media_id: int) -> bool:
        """Cancel an active health check or encode task and wait for cleanup."""
        task = self._active_encode_tasks.get(media_id) or self._active_health_tasks.get(media_id)
        if task is None or task.done():
            return False
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return True

    async def _run_health_job(
        self, media_id: int, file_path: str, library_name: str
    ) -> None:
        from pathlib import Path

        try:
            await self.event_bus.publish(
                "health_started",
                {
                    "media_file_id": media_id,
                    "file_name": Path(file_path).name,
                    "library_name": library_name,
                    "started_at": time.time(),
                    "stage_label": "Starting",
                    "step": 0,
                    "steps": 0,
                    "percent": 0.0,
                },
            )
            await process_health_check(
                media_id, self.config, self.registry, self.session_factory, self.event_bus
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("Unhandled error in health job media_id=%d", media_id)
            await mark_health_failure(
                media_id, self.config, self.session_factory, "health_check", "", -1, str(exc)
            )
        finally:
            self.active_cpu_health = max(0, self.active_cpu_health - 1)
            await self.event_bus.publish("health_finished", {"media_file_id": media_id})

    async def _run_encode_job(self, media_id: int, use_gpu: bool) -> None:
        try:
            await process_encode(
                media_id,
                self.config,
                self.registry,
                self.session_factory,
                use_gpu,
                self.event_bus,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("Unhandled error in encode job media_id=%d", media_id)
            await mark_encode_failure(
                media_id, self.config, self.session_factory, "", -1, str(exc)
            )
        finally:
            if use_gpu:
                self.active_gpu_encodes = max(0, self.active_gpu_encodes - 1)
            else:
                self.active_cpu_encodes = max(0, self.active_cpu_encodes - 1)
