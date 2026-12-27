"""Server-rendered HTML UI routes using FastAPI Jinja2Templates."""

from __future__ import annotations

import json
import math
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.api.routes import (
    STATUS_LABELS,
    _validate_log_category,
    cancel_media_job,
    get_health,
)
from compactarr.db.models import DashboardNotice, EncodeHistory, FileStatus, MediaFile
from compactarr.logs import LOG_CATEGORIES, LOG_CATEGORY_LABELS, disk_space_warning
from compactarr.pipeline.redownload import remove_and_redownload_media
from compactarr.pipeline.reprocess import reprocess_media_file, reprocess_skipped_media_files

TEMPLATES_DIR = Path(__file__).resolve().parent.parent / "templates"
templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

ui_router = APIRouter()
PAGE_SIZE = 25
QUEUE_FAILED_PAGE_SIZE = 10


def _format_bytes(num_bytes: int | None) -> str:
    if num_bytes is None:
        return "—"
    if num_bytes == 0:
        return "0 B"
    sign = "-" if num_bytes < 0 else ""
    abs_b = abs(num_bytes)
    units = ["B", "KB", "MB", "GB", "TB"]
    idx = min(int(math.log(abs_b, 1024)), len(units) - 1)
    val = abs_b / (1024**idx)
    return f"{sign}{val:.0f} B" if idx == 0 else f"{sign}{val:.2f} {units[idx]}"


def _format_elapsed(started_at: float | None) -> str:
    if started_at is None:
        return "0:00"
    elapsed = max(0, int(time.time() - float(started_at)))
    hours, remainder = divmod(elapsed, 3600)
    minutes, seconds = divmod(remainder, 60)
    if hours:
        return f"{hours}:{minutes:02d}:{seconds:02d}"
    return f"{minutes}:{seconds:02d}"


def _active_encode_dict(job: dict[str, Any]) -> dict[str, Any]:
    item = dict(job)
    item["original_human"] = _format_bytes(job.get("original_size_bytes"))
    item["projected_human"] = _format_bytes(job.get("projected_size_bytes"))
    item["elapsed_human"] = _format_elapsed(job.get("started_at"))
    return item


def _active_health_dict(job: dict[str, Any]) -> dict[str, Any]:
    item = dict(job)
    item["elapsed_human"] = _format_elapsed(job.get("started_at"))
    item.setdefault("stage_label", "Starting")
    item.setdefault("step", 0)
    item.setdefault("steps", 0)
    item.setdefault("percent", 0.0)
    return item


def _media_row_dict(m: MediaFile) -> dict[str, Any]:
    proj_pct = (
        round(((m.file_size - m.projected_size_bytes) / m.file_size) * 100.0, 1)
        if m.projected_size_bytes and m.file_size > 0
        else None
    )
    proj_savings = (
        m.file_size - m.projected_size_bytes
        if m.projected_size_bytes and m.file_size > 0
        else None
    )
    video_info = "—"
    audio_info = "—"
    has_target_subtitles: bool | None = None
    if m.probe_metadata_json:
        try:
            probe = json.loads(m.probe_metadata_json)
            vid = probe.get("video") or {}
            if vid.get("codec_name"):
                v_kbps = vid.get("bit_rate_kbps")
                video_info = (
                    f"{vid['codec_name']} · {float(v_kbps):.0f} kbps"
                    if v_kbps
                    else str(vid["codec_name"])
                )
            audio_streams = probe.get("audio_streams") or []
            if audio_streams:
                aud0 = audio_streams[0]
                ch = aud0.get("channels")
                a_kbps = probe.get("primary_audio_bitrate_kbps") or aud0.get("bit_rate_kbps")
                ch_str = f"{ch}ch" if ch else "?"
                audio_info = f"{ch_str} · {float(a_kbps):.0f} kbps" if a_kbps else ch_str
            if "has_target_subtitles" in probe:
                has_target_subtitles = bool(probe["has_target_subtitles"])
        except (ValueError, TypeError, KeyError):
            pass

    return {
        "id": m.id,
        "base_name": Path(m.file_path).name,
        "file_path": m.file_path,
        "library_name": m.library_name,
        "matched_video_profile": m.matched_video_profile,
        "video_info": video_info,
        "audio_info": audio_info,
        "has_target_subtitles": has_target_subtitles,
        "size_human": _format_bytes(m.file_size),
        "projected_human": _format_bytes(m.projected_size_bytes),
        "projected_savings_human": _format_bytes(proj_savings),
        "projected_savings_pct": proj_pct,
        "status": m.status,
        "status_label": STATUS_LABELS.get(m.status, m.status),
        "health_retries": m.health_retries,
        "encode_retries": m.encode_retries,
        "last_error": m.last_error,
        "cancelled": bool(m.cancelled),
    }


def _arr_refresh_row_dict(m: MediaFile) -> dict[str, Any]:
    return {
        "id": m.id,
        "base_name": Path(m.file_path).name,
        "file_path": m.file_path,
        "library_name": m.library_name,
        "attempts": m.arr_refresh_attempts,
        "error": m.arr_refresh_error,
        "pending": m.arr_refresh_pending,
        "updated_at": m.updated_at.strftime("%Y-%m-%d %H:%M") if m.updated_at else "—",
    }


def _total_pages(total: int, page_size: int = PAGE_SIZE) -> int:
    return max(1, math.ceil(total / page_size))


@ui_router.get("/health")
async def root_health(request: Request):
    return await get_health(request)


@ui_router.get("/", response_class=HTMLResponse)
async def ui_dashboard(request: Request):
    session_factory = request.app.state.session_factory
    scheduler = request.app.state.scheduler
    event_bus = request.app.state.event_bus

    async with session_factory() as session:
        counts_rows = (
            await session.execute(
                select(MediaFile.status, func.count(MediaFile.id)).group_by(MediaFile.status)
            )
        ).all()
        counts = {status: count for status, count in counts_rows}

        queue_order = (
            MediaFile.bumped_at.is_(None).asc(),
            MediaFile.bumped_at.desc(),
            MediaFile.created_at.asc(),
        )
        next_health = (
            await session.execute(
                select(MediaFile)
                .where(MediaFile.status == FileStatus.HEALTH_PENDING.value)
                .order_by(*queue_order)
                .limit(10)
            )
        ).scalars().all()

        next_encode = (
            await session.execute(
                select(MediaFile)
                .where(MediaFile.status == FileStatus.ENCODE_PENDING.value)
                .order_by(*queue_order)
                .limit(10)
            )
        ).scalars().all()

    health_queued = counts.get(FileStatus.HEALTH_PENDING.value, 0) + counts.get(
        FileStatus.HEALTH_CHECKING.value, 0
    )
    file_pending = counts.get(FileStatus.FILE_PENDING.value, 0)
    encode_queued = counts.get(FileStatus.ENCODE_PENDING.value, 0) + counts.get(
        FileStatus.ENCODING.value, 0
    )

    active_encodes = [_active_encode_dict(job) for job in event_bus.active_progress.values()]
    active_health = [_active_health_dict(job) for job in event_bus.active_health.values()]

    disk_warning = disk_space_warning(request.app.state.log_service.logs_dir)
    if disk_warning is not None:
        async with session_factory() as session:
            notice = await session.get(DashboardNotice, 1)
        dismissed_until = notice.disk_dismissed_until if notice else None
        if dismissed_until is not None:
            if dismissed_until.tzinfo is None:
                dismissed_until = dismissed_until.replace(tzinfo=UTC)
            if dismissed_until > datetime.now(UTC):
                disk_warning = None

    return templates.TemplateResponse(
        request,
        "dashboard.html",
        {
            "title": "Dashboard",
            "active_tab": "dashboard",
            "pause_state": scheduler.pause_state,
            "disk_warning": disk_warning,
            "health_queued": health_queued,
            "file_pending": file_pending,
            "encode_queued": encode_queued,
            "active_health": active_health,
            "next_health": [_media_row_dict(m) for m in next_health],
            "active_encodes": active_encodes,
            "next_encode": [_media_row_dict(m) for m in next_encode],
            "workers": {
                "health_cpu": {
                    "active": scheduler.active_cpu_health,
                    "max": scheduler.max_cpu_health,
                },
                "encode_gpu": {
                    "active": scheduler.active_gpu_encodes,
                    "max": scheduler.max_gpu_encodes,
                },
                "encode_cpu": {
                    "active": scheduler.active_cpu_encodes,
                    "max": scheduler.max_cpu_encodes,
                },
            },
        },
    )


async def _queue_page_rows(
    session_factory: async_sessionmaker[AsyncSession], statuses: list[str], page: int
) -> tuple[list[MediaFile], int]:
    """Load one paginated queue page in dispatch/display order."""
    async with session_factory() as session:
        total = (
            await session.execute(
                select(func.count(MediaFile.id)).where(MediaFile.status.in_(statuses))
            )
        ).scalar_one()
        queue_order = (
            MediaFile.bumped_at.is_(None).asc(),
            MediaFile.bumped_at.desc(),
            MediaFile.created_at.asc(),
        )
        rows = (
            await session.execute(
                select(MediaFile)
                .where(MediaFile.status.in_(statuses))
                .order_by(*queue_order)
                .limit(QUEUE_FAILED_PAGE_SIZE)
                .offset((page - 1) * QUEUE_FAILED_PAGE_SIZE)
            )
        ).scalars().all()
    return list(rows), total


@ui_router.get("/queues")
async def ui_queues_redirect():
    return RedirectResponse(url="/queues/encode", status_code=307)


@ui_router.get("/queues/encode", response_class=HTMLResponse)
async def ui_encode_queue(request: Request, page: int = Query(default=1, ge=1)):
    session_factory = request.app.state.session_factory
    event_bus = request.app.state.event_bus
    waiting_statuses = [FileStatus.ENCODE_PENDING.value]
    rows, total = await _queue_page_rows(session_factory, waiting_statuses, page)
    async with session_factory() as session:
        by_lib_rows = (
            await session.execute(
                select(
                    MediaFile.library_name,
                    func.count(MediaFile.id),
                    func.coalesce(func.sum(MediaFile.file_size), 0),
                    func.coalesce(func.sum(MediaFile.projected_size_bytes), 0),
                )
                .where(
                    MediaFile.status.in_(waiting_statuses),
                    MediaFile.projected_size_bytes.is_not(None),
                )
                .group_by(MediaFile.library_name)
            )
        ).all()

    projected_by_library = []
    for lib_name, count, orig_b, proj_b in by_lib_rows:
        saved_b = int(orig_b) - int(proj_b)
        pct = f"{(saved_b / int(orig_b)) * 100:.1f}" if orig_b else "0.0"
        projected_by_library.append(
            {
                "library_name": lib_name,
                "count": int(count),
                "saved_human": _format_bytes(saved_b),
                "pct": pct,
            }
        )

    return templates.TemplateResponse(
        request,
        "encode_queue.html",
        {
            "title": "Encodes",
            "active_tab": "encode-queue",
            "active_encodes": [
                _active_encode_dict(job) for job in event_bus.active_progress.values()
            ],
            "items": [_media_row_dict(m) for m in rows],
            "projected_by_library": projected_by_library,
            "total": total,
            "page": page,
            "pages": _total_pages(total, QUEUE_FAILED_PAGE_SIZE),
        },
    )


@ui_router.get("/queues/health", response_class=HTMLResponse)
async def ui_health_queue(request: Request, page: int = Query(default=1, ge=1)):
    event_bus = request.app.state.event_bus
    waiting_statuses = [
        FileStatus.FILE_PENDING.value,
        FileStatus.HEALTH_PENDING.value,
    ]
    rows, total = await _queue_page_rows(
        request.app.state.session_factory, waiting_statuses, page
    )
    return templates.TemplateResponse(
        request,
        "health_queue.html",
        {
            "title": "Health Checks",
            "active_tab": "health-queue",
            "active_health": [
                _active_health_dict(job) for job in event_bus.active_health.values()
            ],
            "items": [_media_row_dict(m) for m in rows],
            "total": total,
            "page": page,
            "pages": _total_pages(total, QUEUE_FAILED_PAGE_SIZE),
        },
    )


@ui_router.get("/failed", response_class=HTMLResponse)
async def ui_failed(
    request: Request,
    encode_page: int = Query(default=1, ge=1),
    health_page: int = Query(default=1, ge=1),
):
    return await _render_failed(
        request,
        encode_page=encode_page,
        health_page=health_page,
    )


async def _render_failed(
    request: Request,
    *,
    encode_page: int,
    health_page: int,
):
    session_factory = request.app.state.session_factory
    encode_filter = or_(
        MediaFile.status == FileStatus.ENCODE_FAILED.value,
        (MediaFile.status == FileStatus.PERMANENTLY_FAILED.value)
        & (MediaFile.probe_metadata_json.is_not(None)),
    )
    health_filter = or_(
        MediaFile.status == FileStatus.HEALTH_FAILED.value,
        (MediaFile.status == FileStatus.PERMANENTLY_FAILED.value)
        & (MediaFile.probe_metadata_json.is_(None)),
    )

    async with session_factory() as session:
        encode_total = (
            await session.execute(select(func.count(MediaFile.id)).where(encode_filter))
        ).scalar_one()
        encode_rows = (
            await session.execute(
                select(MediaFile)
                .where(encode_filter)
                .order_by(MediaFile.updated_at.desc())
                .limit(QUEUE_FAILED_PAGE_SIZE)
                .offset((encode_page - 1) * QUEUE_FAILED_PAGE_SIZE)
            )
        ).scalars().all()

        health_total = (
            await session.execute(select(func.count(MediaFile.id)).where(health_filter))
        ).scalar_one()
        health_rows = (
            await session.execute(
                select(MediaFile)
                .where(health_filter)
                .order_by(MediaFile.updated_at.desc())
                .limit(QUEUE_FAILED_PAGE_SIZE)
                .offset((health_page - 1) * QUEUE_FAILED_PAGE_SIZE)
            )
        ).scalars().all()

        # Only the 10 most recent Sonarr/Radarr notification failures are shown.
        arr_refresh_rows = (
            await session.execute(
                select(MediaFile)
                .where(MediaFile.arr_refresh_error.is_not(None))
                .order_by(MediaFile.updated_at.desc())
                .limit(10)
            )
        ).scalars().all()

    return templates.TemplateResponse(
        request,
        "failed.html",
        {
            "title": "Failed",
            "active_tab": "failed",
            "delete_on_redownload": request.app.state.config.general.delete_on_redownload,
            "encode_items": [_media_row_dict(m) for m in encode_rows],
            "encode_total": encode_total,
            "encode_page": encode_page,
            "encode_pages": _total_pages(encode_total, QUEUE_FAILED_PAGE_SIZE),
            "health_items": [_media_row_dict(m) for m in health_rows],
            "health_total": health_total,
            "health_page": health_page,
            "health_pages": _total_pages(health_total, QUEUE_FAILED_PAGE_SIZE),
            "arr_refresh_items": [_arr_refresh_row_dict(m) for m in arr_refresh_rows],
        },
    )


@ui_router.get("/history", response_class=HTMLResponse)
async def ui_history(request: Request, page: int = Query(default=1, ge=1)):
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        total = (
            await session.execute(select(func.count(EncodeHistory.id)))
        ).scalar_one()
        rows = (
            await session.execute(
                select(EncodeHistory)
                .order_by(EncodeHistory.completed_at.desc())
                .limit(PAGE_SIZE)
                .offset((page - 1) * PAGE_SIZE)
            )
        ).scalars().all()
        by_lib_rows = (
            await session.execute(
                select(
                    EncodeHistory.library_name,
                    func.count(EncodeHistory.id),
                    func.coalesce(func.sum(EncodeHistory.original_size_bytes), 0),
                    func.coalesce(func.sum(EncodeHistory.space_saved_bytes), 0),
                )
                .where(EncodeHistory.outcome == "encoded")
                .group_by(EncodeHistory.library_name)
            )
        ).all()
        skipped_total = (
            await session.execute(
                select(func.count(MediaFile.id)).where(
                    MediaFile.status == FileStatus.SKIPPED_COMPLIANT.value
                )
            )
        ).scalar_one()

    by_library = []
    for lib_name, count, orig_b, saved_b in by_lib_rows:
        pct = f"{(int(saved_b) / int(orig_b)) * 100:.1f}" if orig_b else "0.0"
        by_library.append(
            {
                "library_name": lib_name,
                "count": int(count),
                "saved_human": _format_bytes(int(saved_b)),
                "pct": pct,
            }
        )

    items = [
        {
            "id": h.id,
            "media_file_id": h.media_file_id,
            "base_name": Path(h.output_path).name,
            "output_path": h.output_path,
            "library_name": h.library_name,
            "video_profile": h.video_profile,
            "encoder_used": h.encoder_used,
            "outcome": h.outcome,
            "original_human": _format_bytes(h.original_size_bytes),
            "new_human": _format_bytes(h.new_size_bytes),
            "saved_human": _format_bytes(h.space_saved_bytes),
            "duration_seconds": round(h.duration_seconds, 1),
        }
        for h in rows
    ]
    return templates.TemplateResponse(
        request,
        "history.html",
        {
            "title": "History",
            "active_tab": "history",
            "by_library": by_library,
            "items": items,
            "total": total,
            "skipped_total": skipped_total,
            "page": page,
            "pages": _total_pages(total),
        },
    )


@ui_router.post("/ui/scan")
async def ui_trigger_scan(request: Request):
    request.app.state.scheduler.trigger_scan_now()
    return RedirectResponse(url="/", status_code=303)


@ui_router.post("/ui/pause")
async def ui_pause_all(request: Request):
    await request.app.state.scheduler.pause_now()
    return RedirectResponse(url="/", status_code=303)


@ui_router.post("/ui/pause-after-current")
async def ui_pause_after_current(request: Request):
    await request.app.state.scheduler.pause_after_current()
    return RedirectResponse(url="/", status_code=303)


@ui_router.post("/ui/resume")
async def ui_resume(request: Request):
    await request.app.state.scheduler.resume()
    return RedirectResponse(url="/", status_code=303)


@ui_router.post("/ui/queues/{media_id}/bump")
async def ui_bump_queue_item(
    media_id: int,
    request: Request,
    page: int = Query(default=1, ge=1),
    kind: str = Query(default="encode", pattern="^(encode|health)$"),
):
    session_factory = request.app.state.session_factory
    bumpable = {
        FileStatus.FILE_PENDING.value,
        FileStatus.HEALTH_PENDING.value,
        FileStatus.ENCODE_PENDING.value,
    }
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is not None and media.status in bumpable:
            media.bumped_at = datetime.now(UTC)
            await session.commit()
    target = "/queues/health" if kind == "health" else "/queues/encode"
    return RedirectResponse(url=f"{target}?page={page}", status_code=303)


@ui_router.post("/ui/queues/{media_id}/cancel")
async def ui_cancel_queue_item(
    media_id: int,
    request: Request,
    page: int = Query(default=1, ge=1),
    kind: str = Query(default="encode", pattern="^(encode|health|dashboard)$"),
):
    try:
        await cancel_media_job(
            media_id,
            request.app.state.scheduler,
            request.app.state.session_factory,
            request.app.state.event_bus,
        )
    except ValueError:
        pass
    if kind == "dashboard":
        return RedirectResponse(url="/", status_code=303)
    target = "/queues/health" if kind == "health" else "/queues/encode"
    return RedirectResponse(url=f"{target}?page={page}", status_code=303)


@ui_router.post("/ui/history/reprocess-skipped")
async def ui_reprocess_skipped_history(
    request: Request,
    page: int = Query(default=1, ge=1),
):
    await reprocess_skipped_media_files(
        request.app.state.config,
        request.app.state.library_registry,
        request.app.state.session_factory,
        request.app.state.event_bus,
    )
    return RedirectResponse(url=f"/history?page={page}", status_code=303)


@ui_router.post("/ui/history/{media_file_id}/reprocess")
async def ui_reprocess_history(
    media_file_id: int,
    request: Request,
    page: int = Query(default=1, ge=1),
):
    try:
        await reprocess_media_file(
            media_file_id,
            request.app.state.config,
            request.app.state.library_registry,
            request.app.state.session_factory,
            request.app.state.event_bus,
        )
    except (OSError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return RedirectResponse(url=f"/history?page={page}", status_code=303)


@ui_router.post("/ui/failed/{media_id}/retry")
async def ui_retry_failed(media_id: int, request: Request):
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is not None:
            if (
                media.status == FileStatus.ENCODE_FAILED.value
                or media.status == FileStatus.PERMANENTLY_FAILED.value
            ) and media.probe_metadata_json:
                media.status = FileStatus.ENCODE_PENDING.value
                media.encode_retries = 0
            else:
                # No probe metadata (e.g. the source changed during encode) means the
                # file must be re-probed before another encode is attempted.
                media.status = FileStatus.HEALTH_PENDING.value
                media.health_retries = 0
                media.matched_video_profile = None
                media.projected_size_bytes = None
                media.content_hash = None
            media.next_retry_at = None
            media.last_error = None
            media.cancelled = False
            media.bumped_at = None
            await session.commit()
    return RedirectResponse(url="/failed", status_code=303)


@ui_router.post("/ui/failed/{media_id}/remove-redownload")
async def ui_remove_redownload_failed(media_id: int, request: Request):
    try:
        await remove_and_redownload_media(
            media_id,
            request.app.state.config,
            request.app.state.library_registry,
            request.app.state.session_factory,
        )
    except (OSError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return RedirectResponse(url="/failed", status_code=303)


@ui_router.get("/logs", response_class=HTMLResponse)
async def ui_logs(request: Request):
    service = request.app.state.log_service
    categories = []
    for category in LOG_CATEGORIES:
        effective = service.effective(category)
        files = []
        for entry in service.list_files(category):
            files.append(
                {
                    **entry,
                    "modified_human": entry["modified_at"].strftime("%Y-%m-%d %H:%M"),
                }
            )
        categories.append(
            {
                "key": category,
                "label": LOG_CATEGORY_LABELS[category],
                "format": effective.format,
                "daily_time": effective.daily_time,
                "keep": effective.keep,
                "compressed_keep": effective.compressed_keep,
                "files": files,
            }
        )
    return templates.TemplateResponse(
        request,
        "logs.html",
        {"title": "Logs", "active_tab": "logs", "categories": categories},
    )


@ui_router.post("/ui/logs/{category}/generate")
async def ui_generate_log(request: Request, category: str):
    _validate_log_category(category)
    path = await request.app.state.log_service.generate(category)
    return FileResponse(path, filename=path.name)


@ui_router.get("/ui/logs/{category}/files/{filename}")
async def ui_download_log(request: Request, category: str, filename: str):
    _validate_log_category(category)
    path = request.app.state.log_service.resolve_download(category, filename)
    if path is None:
        raise HTTPException(status_code=404, detail="Log file not found")
    return FileResponse(path, filename=path.name)


@ui_router.post("/ui/dashboard/disk-warning/dismiss")
async def ui_dismiss_disk_warning(request: Request):
    async with request.app.state.session_factory() as session:
        notice = await session.get(DashboardNotice, 1)
        if notice is None:
            notice = DashboardNotice(id=1)
            session.add(notice)
        notice.disk_dismissed_until = datetime.now(UTC) + timedelta(hours=24)
        await session.commit()
    return RedirectResponse(url="/", status_code=303)


@ui_router.get("/settings", response_class=HTMLResponse)
async def ui_settings(request: Request):
    return templates.TemplateResponse(
        request,
        "settings.html",
        {
            "title": "Settings",
            "active_tab": "settings",
        },
    )
