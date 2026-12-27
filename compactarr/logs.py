"""Per-category log capture, formatting, daily rotation, retention, and live streaming."""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
import os
import re
import shutil
import threading
from datetime import UTC, datetime, time
from pathlib import Path
from typing import Any

from compactarr.config import AppConfig

LOG_CATEGORIES = ("main", "encode", "health", "sonarr", "radarr", "failed")
LOG_CATEGORY_LABELS = {
    "main": "Main",
    "encode": "Encode",
    "health": "Health Check",
    "sonarr": "Sonarr",
    "radarr": "Radarr",
    "failed": "Failed",
}

_FORMAT_EXTENSIONS = {"json": ".json", "syslog": ".log", "clf": ".log", "elf": ".log"}
_SEGMENT_NAME_RE = re.compile(r"^[A-Za-z0-9._-]+$")
logger = logging.getLogger(__name__)


def _format_bytes(num_bytes: int | None) -> str:
    if num_bytes is None or num_bytes < 0:
        return "—"
    if num_bytes == 0:
        return "0 B"
    units = ["B", "KB", "MB", "GB", "TB"]
    size = float(num_bytes)
    for unit in units:
        if size < 1024 or unit == units[-1]:
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def _sanitize(text: str) -> str:
    """Collapse embedded newlines so text formats stay one record per line."""
    return text.replace("\r\n", "\\n").replace("\n", "\\n").replace("\r", "\\n")


def format_log_record(
    fmt: str,
    *,
    timestamp: datetime,
    level: str,
    logger_name: str,
    message: str,
    exc_text: str | None = None,
    pid: int | None = None,
) -> str:
    """Render one log record in the requested format. See README 'Log formats'."""
    ts_utc = timestamp.astimezone(UTC)
    if fmt == "json":
        payload: dict[str, Any] = {
            "timestamp": ts_utc.isoformat().replace("+00:00", "Z"),
            "level": level,
            "logger": logger_name,
            "message": message,
        }
        if exc_text:
            payload["exception"] = exc_text.rstrip()
        return json.dumps(payload, ensure_ascii=False)
    clean = _sanitize(message)
    if exc_text:
        clean = f"{clean} | exception: {_sanitize(exc_text.rstrip())}"
    if fmt == "syslog":
        stamp = ts_utc.strftime("%b %d %H:%M:%S")
        return f"{stamp} compactarr[{pid or os.getpid()}] {level} {logger_name}: {clean}"
    if fmt == "clf":
        stamp = ts_utc.strftime("%d/%b/%Y:%H:%M:%S +0000")
        return f'- - - [{stamp}] "{level} {logger_name} {clean}"'
    if fmt == "elf":
        quoted = clean.replace("\\", "\\\\").replace('"', '\\"')
        return (
            f'{ts_utc:%Y-%m-%d} {ts_utc:%H:%M:%S} {level} {logger_name} "{quoted}"'
        )
    raise ValueError(f"Unsupported log format {fmt!r}")


ELF_HEADER = "#Fields: date time level logger message"


def log_category_for(
    logger_name: str, arr_kind: str | None = None, levelno: int = 0
) -> list[str]:
    """Route a record to its category list (failed is an additional copy for ERROR+)."""
    if arr_kind in {"sonarr", "radarr"}:
        categories = [arr_kind]
    elif logger_name == "compactarr.pipeline.encoder" or logger_name.startswith(
        "compactarr.pipeline.encoder."
    ):
        categories = ["encode"]
    elif logger_name == "compactarr.pipeline.health_check" or logger_name.startswith(
        "compactarr.pipeline.health_check."
    ):
        categories = ["health"]
    else:
        categories = ["main"]
    if levelno >= logging.ERROR and "failed" not in categories:
        categories.append("failed")
    return categories


def disk_space_warning(path: Path) -> dict[str, Any] | None:
    """Return warning details when free space on ``path``'s filesystem is under 10%."""
    target = path if path.exists() else path.parent
    try:
        usage = shutil.disk_usage(target)
    except OSError:
        return None
    if usage.total <= 0:
        return None
    free_pct = usage.free / usage.total * 100.0
    if free_pct >= 10.0:
        return None
    return {
        "free_bytes": usage.free,
        "total_bytes": usage.total,
        "free_pct": round(free_pct, 1),
        "free_human": _format_bytes(usage.free),
        "total_human": _format_bytes(usage.total),
    }


class _LogCaptureHandler(logging.Handler):
    def __init__(self, service: LogService) -> None:
        super().__init__(level=logging.INFO)
        self._service = service

    def emit(self, record: logging.LogRecord) -> None:
        try:
            self._service.handle_record(record)
        except Exception:  # noqa: BLE001 -- logging must never crash the app
            self.handleError(record)


class LogService:
    """Captures log records into per-category segment files with daily retention."""

    def __init__(self, logs_dir: Path, config: AppConfig) -> None:
        self.logs_dir = logs_dir
        self.config = config
        self._lock = threading.Lock()
        self._current: dict[str, tuple[Path, Any]] = {}
        self._subscribers: dict[str, set[asyncio.Queue[str]]] = {
            category: set() for category in LOG_CATEGORIES
        }
        self._loop: asyncio.AbstractEventLoop | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self._handler: _LogCaptureHandler | None = None
        self._rotated_on: dict[str, Any] = {}

    # -- lifecycle ---------------------------------------------------------

    def reload_config(self, config: AppConfig) -> None:
        self.config = config

    def effective(self, category: str):
        return self.config.general.logs.effective(category)

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._stop.clear()
        logging.getLogger("compactarr").setLevel(logging.INFO)
        if self._handler is None:
            self._handler = _LogCaptureHandler(self)
            logging.getLogger().addHandler(self._handler)
        for category in LOG_CATEGORIES:
            await asyncio.to_thread(self._apply_retention, category)
        self._task = asyncio.create_task(self._rotation_loop(), name="compactarr-log-rotation")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._handler is not None:
            logging.getLogger().removeHandler(self._handler)
            self._handler = None
        with self._lock:
            for path, handle in self._current.values():
                try:
                    handle.close()
                except OSError:
                    pass
            self._current.clear()

    # -- capture -----------------------------------------------------------

    def handle_record(self, record: logging.LogRecord) -> None:
        arr_kind = getattr(record, "arr_kind", None)
        categories = log_category_for(record.name, arr_kind, record.levelno)
        exc_text = None
        if record.exc_info and record.exc_info[0] is not None:
            exc_text = logging.Formatter().formatException(record.exc_info)
        timestamp = datetime.fromtimestamp(record.created, tz=UTC)
        message = record.getMessage()
        for category in categories:
            line = format_log_record(
                self.effective(category).format,
                timestamp=timestamp,
                level=record.levelname,
                logger_name=record.name,
                message=message,
                exc_text=exc_text,
                pid=record.process,
            )
            self._write_line(category, line)
            self._fanout(category, line)

    def _write_line(self, category: str, line: str) -> None:
        with self._lock:
            entry = self._current.get(category)
            if entry is None:
                entry = self._open_segment_locked(category)
            handle = entry[1]
            handle.write(line + "\n")
            handle.flush()

    def _open_segment_locked(self, category: str, when: datetime | None = None):
        when = when or datetime.now(UTC)
        fmt = self.effective(category).format
        directory = self.category_dir(category)
        directory.mkdir(parents=True, exist_ok=True)
        base = f"{category}-{when:%Y%m%d-%H%M%S}{_FORMAT_EXTENSIONS[fmt]}"
        path = directory / base
        suffix = 1
        while path.exists() and path.stat().st_size > 0:
            suffix += 1
            path = directory / f"{path.stem}-{suffix}{path.suffix}"
        is_new = not path.exists() or path.stat().st_size == 0
        handle = path.open("a", encoding="utf-8")
        if fmt == "elf" and is_new:
            handle.write(ELF_HEADER + "\n")
            handle.flush()
        self._current[category] = (path, handle)
        return path, handle

    def _close_segment_locked(self, category: str) -> Path | None:
        entry = self._current.pop(category, None)
        if entry is None:
            return None
        path, handle = entry
        try:
            handle.flush()
            handle.close()
        except OSError:
            pass
        return path

    def _publish(self, category: str, line: str) -> None:
        for queue in list(self._subscribers.get(category, ())):
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                queue.put_nowait(line)
            except asyncio.QueueFull:
                pass

    def _fanout(self, category: str, line: str) -> None:
        if not self._subscribers.get(category):
            return
        loop = self._loop
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if loop is not None and running is not loop:
            loop.call_soon_threadsafe(self._publish, category, line)
        else:
            self._publish(category, line)

    def subscribe(self, category: str) -> asyncio.Queue[str]:
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=512)
        self._subscribers.setdefault(category, set()).add(queue)
        return queue

    def unsubscribe(self, category: str, queue: asyncio.Queue[str]) -> None:
        self._subscribers.get(category, set()).discard(queue)

    # -- rotation / retention ----------------------------------------------

    def category_dir(self, category: str) -> Path:
        return self.logs_dir / category

    def _rotate_sync(self, category: str, *, force_create: bool = False) -> Path | None:
        with self._lock:
            closed = self._close_segment_locked(category)
            if closed is None and force_create:
                when = datetime.now(UTC)
                fmt = self.effective(category).format
                directory = self.category_dir(category)
                directory.mkdir(parents=True, exist_ok=True)
                closed = directory / (
                    f"{category}-{when:%Y%m%d-%H%M%S}{_FORMAT_EXTENSIONS[fmt]}"
                )
                if fmt == "elf":
                    closed.write_text(ELF_HEADER + "\n", encoding="utf-8")
                else:
                    closed.touch(exist_ok=True)
            self._rotated_on[category] = datetime.now().date()
            return closed

    async def rotate(self, category: str, *, force_create: bool = False) -> Path | None:
        path = await asyncio.to_thread(self._rotate_sync, category, force_create=force_create)
        if path is not None:
            await asyncio.to_thread(self._apply_retention, category)
        return path

    async def generate(self, category: str) -> Path:
        path = await self.rotate(category, force_create=True)
        assert path is not None  # force_create guarantees a file
        return path

    def _segment_files(self, category: str) -> list[Path]:
        directory = self.category_dir(category)
        if not directory.is_dir():
            return []
        files = [
            p
            for p in directory.iterdir()
            if p.is_file()
            and (
                (p.name.startswith(f"{category}-") and not p.name.endswith(".gz"))
                or p.name.startswith(f"{category}-") and p.name.endswith(".gz")
            )
        ]
        return sorted(files, key=lambda p: (p.name, p.stat().st_mtime), reverse=True)

    def _apply_retention(self, category: str) -> None:
        settings = self.effective(category)
        files = self._segment_files(category)
        # Never compress/delete the segment currently being written.
        with self._lock:
            current_paths = {path for path, _ in self._current.values()}
        plain = [f for f in files if not f.name.endswith(".gz") and f not in current_paths]
        compressed = [f for f in files if f.name.endswith(".gz")]
        kept_archives = compressed[: settings.compressed_keep]
        for old in compressed[settings.compressed_keep :]:
            old.unlink(missing_ok=True)
        archive_slots = max(0, settings.compressed_keep - len(kept_archives))
        excess = plain[settings.keep :]
        for index, path in enumerate(excess):
            if index < archive_slots:
                gz_path = path.with_name(path.name + ".gz")
                with path.open("rb") as src, gzip.open(gz_path, "wb") as dst:
                    shutil.copyfileobj(src, dst)
                path.unlink(missing_ok=True)
            else:
                path.unlink(missing_ok=True)

    async def apply_retention(self, category: str) -> None:
        await asyncio.to_thread(self._apply_retention, category)

    async def _rotation_loop(self) -> None:
        while not self._stop.is_set():
            try:
                now = datetime.now()
                for category in LOG_CATEGORIES:
                    daily = self.effective(category).daily_time
                    hour, minute = (int(part) for part in daily.split(":", 1))
                    if (
                        now.time() >= time(hour, minute)
                        and self._rotated_on.get(category) != now.date()
                    ):
                        await self.rotate(category)
            except Exception:
                logger.exception("Error in log rotation loop")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=30.0)
            except TimeoutError:
                continue

    # -- listing / download / tail ------------------------------------------

    def list_files(self, category: str) -> list[dict[str, Any]]:
        result = []
        for path in self._segment_files(category):
            try:
                stat = path.stat()
            except OSError:
                continue
            result.append(
                {
                    "name": path.name,
                    "size_bytes": stat.st_size,
                    "size_human": _format_bytes(stat.st_size),
                    "modified_at": datetime.fromtimestamp(stat.st_mtime, tz=UTC),
                    "compressed": path.name.endswith(".gz"),
                }
            )
        return result

    def resolve_download(self, category: str, filename: str) -> Path | None:
        if category not in LOG_CATEGORIES or not _SEGMENT_NAME_RE.fullmatch(filename or ""):
            return None
        directory = self.category_dir(category).resolve()
        target = (directory / filename).resolve()
        if target.parent != directory or not target.is_file():
            return None
        return target

    def read_tail(self, category: str, lines: int = 200) -> list[str]:
        with self._lock:
            entry = self._current.get(category)
            current_path = entry[0] if entry else None
        path = current_path
        if path is None:
            plain = [f for f in self._segment_files(category) if not f.name.endswith(".gz")]
            path = plain[0] if plain else None
        if path is None or not path.is_file():
            return []
        try:
            with path.open("r", encoding="utf-8", errors="replace") as handle:
                tail = handle.readlines()[-lines:]
        except OSError:
            return []
        return [line.rstrip("\n") for line in tail]
