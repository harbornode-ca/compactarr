"""Background pipeline scheduler for scanning, retries, and bounded worker pools."""

from __future__ import annotations

import asyncio
import logging
import shutil
from datetime import UTC, datetime

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.config import AppConfig
from compactarr.db.models import FileStatus, MediaFile
from compactarr.pipeline.encoder import mark_encode_failure, process_encode
from compactarr.pipeline.events import EventBus
from compactarr.pipeline.health_check import mark_health_failure, process_health_check
from compactarr.pipeline.scanner import scan_libraries
from compactarr.pipeline.stability import check_pending_files

logger = logging.getLogger(__name__)

STABILITY_TICK_SECONDS = 1.0


def cleanup_orphaned_temp_files(config: AppConfig) -> int:
    """Remove orphaned encode-dir folders and *.compactarr_tmp library files on startup."""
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

    for lib in config.library:
        for check_dir in {lib.effective_import_path, lib.effective_export_path}:
            if not check_dir.exists() or not check_dir.is_dir():
                continue
            for tmp_file in check_dir.rglob("*.compactarr_tmp"):
                if not tmp_file.is_file():
                    continue
                target_file = tmp_file.with_name(tmp_file.name.removesuffix(".compactarr_tmp"))
                target_exists = target_file.exists() and target_file.stat().st_size > 0
                has_sibling_original = any(
                    p != tmp_file and not p.name.endswith(".compactarr_tmp")
                    for p in tmp_file.parent.glob(f"{target_file.stem}.*")
                )
                if not target_exists and not has_sibling_original:
                    logger.error(
                        "Preserving orphaned temp file %s because neither target nor original exists",
                        tmp_file,
                    )
                    continue
                try:
                    tmp_file.unlink()
                    removed += 1
                except OSError as exc:
                    logger.warning(
                        "Failed to remove orphaned library temp %s: %s", tmp_file, exc
                    )

    if removed:
        logger.info("Cleaned up %d orphaned temporary file(s)/folder(s) on startup", removed)
    return removed


class PipelineScheduler:
    """Coordinates periodic scans, retry promotion, and CPU/GPU worker slots."""

    def __init__(
        self,
        config: AppConfig,
        session_factory: async_sessionmaker[AsyncSession],
        event_bus: EventBus,
    ) -> None:
        self.config = config
        self.session_factory = session_factory
        self.event_bus = event_bus
        self._stop_event = asyncio.Event()
        self._scan_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._active_jobs: set[asyncio.Task[None]] = set()
        self.active_cpu_health = 0
        self.active_gpu_health = 0
        self.active_cpu_encodes = 0
        self.active_gpu_encodes = 0

    @property
    def max_cpu_health(self) -> int:
        hw = self.config.hardware_accel
        return hw.cpu.health if hw.allow_cpu.health else 0

    @property
    def max_gpu_health(self) -> int:
        return self.config.hardware_accel.gpu.health

    @property
    def max_health_workers(self) -> int:
        return self.max_cpu_health + self.max_gpu_health

    @property
    def max_cpu_encodes(self) -> int:
        hw = self.config.hardware_accel
        return hw.cpu.encodes if hw.allow_cpu.encode else 0

    @property
    def max_gpu_encodes(self) -> int:
        return self.config.hardware_accel.gpu.encodes

    async def recover_stuck_jobs(self) -> None:
        """Clean orphaned temp files and reset in-flight states from an unclean shutdown."""
        await asyncio.to_thread(cleanup_orphaned_temp_files, self.config)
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
        interval_sec = max(60, self.config.general.scan.time * 60)
        while not self._stop_event.is_set():
            try:
                await scan_libraries(self.config, self.session_factory, self.event_bus)
            except Exception:
                logger.exception("Error during library scan")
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
                await self._dispatch_health_checks()
                await self._dispatch_encodes()
            except Exception:
                logger.exception("Error in worker dispatch loop")
            await asyncio.sleep(1.5)

    async def _dispatch_health_checks(self) -> None:
        gpu_avail = max(0, self.max_gpu_health - self.active_gpu_health)
        cpu_avail = max(0, self.max_cpu_health - self.active_cpu_health)
        available = gpu_avail + cpu_avail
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
            if self.active_gpu_health < self.max_gpu_health:
                self.active_gpu_health += 1
                use_gpu = True
            else:
                self.active_cpu_health += 1
                use_gpu = False
            task = asyncio.create_task(
                self._run_health_job(media_id, file_path, lib_name, use_gpu=use_gpu)
            )
            self._track_job(task)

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
            self._track_job(task)

    def _track_job(self, task: asyncio.Task[None]) -> None:
        self._active_jobs.add(task)
        task.add_done_callback(self._active_jobs.discard)

    async def _run_health_job(
        self, media_id: int, file_path: str, library_name: str, *, use_gpu: bool
    ) -> None:
        from pathlib import Path

        try:
            await self.event_bus.publish(
                "health_started",
                {
                    "media_file_id": media_id,
                    "file_name": Path(file_path).name,
                    "library_name": library_name,
                    "worker_type": "GPU" if use_gpu else "CPU",
                },
            )
            await process_health_check(
                media_id, self.config, self.session_factory, self.event_bus
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("Unhandled error in health job media_id=%d", media_id)
            await mark_health_failure(
                media_id, self.config, self.session_factory, "health_check", "", -1, str(exc)
            )
        finally:
            if use_gpu:
                self.active_gpu_health = max(0, self.active_gpu_health - 1)
            else:
                self.active_cpu_health = max(0, self.active_cpu_health - 1)
            await self.event_bus.publish("health_finished", {"media_file_id": media_id})

    async def _run_encode_job(self, media_id: int, use_gpu: bool) -> None:
        try:
            await process_encode(
                media_id, self.config, self.session_factory, use_gpu, self.event_bus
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
