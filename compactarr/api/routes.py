"""REST and WebSocket endpoints for Compactarr."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from sqlalchemy import func, select

from compactarr.db.models import EncodeHistory, FileStatus, JobLog, MediaFile
from compactarr.pipeline.reprocess import (
    REPROCESSABLE_STATUSES,
    reprocess_media_file,
    reprocess_skipped_media_files,
)

router = APIRouter(prefix="/api")

HEALTH_QUEUE_STATUSES = [
    FileStatus.FILE_PENDING.value,
    FileStatus.HEALTH_PENDING.value,
    FileStatus.HEALTH_CHECKING.value,
]

STATUS_LABELS = {
    FileStatus.FILE_PENDING.value: "Pending",
    FileStatus.HEALTH_PENDING.value: "Queued",
    FileStatus.HEALTH_CHECKING.value: "Processing",
}

ENCODE_QUEUE_STATUSES = [
    FileStatus.ENCODE_PENDING.value,
    FileStatus.ENCODING.value,
]

QUEUE_STATUSES = HEALTH_QUEUE_STATUSES + ENCODE_QUEUE_STATUSES

FAILED_STATUSES = [
    FileStatus.HEALTH_FAILED.value,
    FileStatus.ENCODE_FAILED.value,
    FileStatus.PERMANENTLY_FAILED.value,
]


def _iso_utc(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _serialize_media(m: MediaFile) -> dict[str, Any]:
    proj_pct = (
        round(((m.file_size - m.projected_size_bytes) / m.file_size) * 100.0, 1)
        if m.projected_size_bytes and m.file_size > 0
        else None
    )
    return {
        "id": m.id,
        "library_name": m.library_name,
        "file_path": m.file_path,
        "file_size": m.file_size,
        "projected_size_bytes": m.projected_size_bytes,
        "projected_savings_pct": proj_pct,
        "status": m.status,
        "status_label": STATUS_LABELS.get(m.status, m.status),
        "matched_video_profile": m.matched_video_profile,
        "health_retries": m.health_retries,
        "encode_retries": m.encode_retries,
        "next_retry_at": _iso_utc(m.next_retry_at),
        "last_error": m.last_error,
        "updated_at": _iso_utc(m.updated_at),
    }


@router.get("/health")
async def get_health(request: Request) -> dict[str, Any]:
    scheduler = request.app.state.scheduler
    config = request.app.state.config
    return {
        "status": "ok",
        "libraries": [lib.name for lib in config.library],
        "workers": {
            "health_cpu": {
                "active": scheduler.active_cpu_health,
                "max": scheduler.max_cpu_health,
            },
            "health_gpu": {
                "active": scheduler.active_gpu_health,
                "max": scheduler.max_gpu_health,
            },
            "encode_gpu": {
                "active": scheduler.active_gpu_encodes,
                "max": scheduler.max_gpu_encodes,
                "gpu_type": config.hardware_accel.gpu_type,
            },
            "encode_cpu": {
                "active": scheduler.active_cpu_encodes,
                "max": scheduler.max_cpu_encodes,
            },
        },
    }


@router.get("/dashboard")
async def get_dashboard(request: Request) -> dict[str, Any]:
    session_factory = request.app.state.session_factory
    scheduler = request.app.state.scheduler
    event_bus = request.app.state.event_bus

    async with session_factory() as session:
        counts_rows = (
            await session.execute(
                select(MediaFile.status, func.count(MediaFile.id)).group_by(MediaFile.status)
            )
        ).all()
        status_counts = {status: count for status, count in counts_rows}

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

        totals = (
            await session.execute(
                select(
                    func.count(EncodeHistory.id),
                    func.coalesce(func.sum(EncodeHistory.original_size_bytes), 0),
                    func.coalesce(func.sum(EncodeHistory.new_size_bytes), 0),
                    func.coalesce(func.sum(EncodeHistory.space_saved_bytes), 0),
                ).where(EncodeHistory.outcome == "encoded")
            )
        ).one()

    return {
        "status_counts": status_counts,
        "active_health_checks": list(event_bus.active_health.values()),
        "next_health_queue": [_serialize_media(m) for m in next_health],
        "active_encodes": list(event_bus.active_progress.values()),
        "next_encode_queue": [_serialize_media(m) for m in next_encode],
        "workers": {
            "health_cpu": {
                "active": scheduler.active_cpu_health,
                "max": scheduler.max_cpu_health,
            },
            "health_gpu": {
                "active": scheduler.active_gpu_health,
                "max": scheduler.max_gpu_health,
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
        "stats": {
            "total_encoded_files": int(totals[0] or 0),
            "total_original_bytes": int(totals[1] or 0),
            "total_new_bytes": int(totals[2] or 0),
            "total_saved_bytes": int(totals[3] or 0),
        },
    }


@router.get("/queues")
async def get_queues(
    request: Request,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        items = (
            await session.execute(
                select(MediaFile)
                .where(MediaFile.status.in_(QUEUE_STATUSES))
                .order_by(
                    MediaFile.bumped_at.is_(None).asc(),
                    MediaFile.bumped_at.desc(),
                    MediaFile.created_at.asc(),
                )
                .limit(limit)
                .offset(offset)
            )
        ).scalars().all()
        total = (
            await session.execute(
                select(func.count(MediaFile.id)).where(MediaFile.status.in_(QUEUE_STATUSES))
            )
        ).scalar_one()
    return {"total": total, "items": [_serialize_media(m) for m in items]}


BUMPABLE_QUEUE_STATUSES = {
    FileStatus.FILE_PENDING.value,
    FileStatus.HEALTH_PENDING.value,
    FileStatus.ENCODE_PENDING.value,
}


@router.post("/queues/{media_id}/bump")
async def bump_queue_item(media_id: int, request: Request) -> dict[str, Any]:
    session_factory = request.app.state.session_factory
    event_bus = request.app.state.event_bus
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            raise HTTPException(status_code=404, detail="Media file not found")
        if media.status not in BUMPABLE_QUEUE_STATUSES:
            raise HTTPException(
                status_code=409,
                detail=f"Only waiting queue items can be bumped (status={media.status})",
            )
        media.bumped_at = datetime.now(UTC)
        await session.commit()
        serialized = _serialize_media(media)

    await event_bus.publish("queue_updated", {"media_file_id": media_id})
    return {"item": serialized}


@router.get("/failed")
async def get_failed(
    request: Request,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        items = (
            await session.execute(
                select(MediaFile)
                .where(MediaFile.status.in_(FAILED_STATUSES))
                .order_by(MediaFile.updated_at.desc())
                .limit(limit)
                .offset(offset)
            )
        ).scalars().all()
        total = (
            await session.execute(
                select(func.count(MediaFile.id)).where(MediaFile.status.in_(FAILED_STATUSES))
            )
        ).scalar_one()
    return {"total": total, "items": [_serialize_media(m) for m in items]}


@router.get("/failed/{media_id}/logs")
async def get_failed_logs(media_id: int, request: Request) -> dict[str, Any]:
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            raise HTTPException(status_code=404, detail="Media file not found")
        logs = (
            await session.execute(
                select(JobLog)
                .where(JobLog.media_file_id == media_id)
                .order_by(JobLog.created_at.desc())
            )
        ).scalars().all()
    return {
        "media_file": _serialize_media(media),
        "logs": [
            {
                "id": log.id,
                "stage": log.stage,
                "command": log.command,
                "exit_code": log.exit_code,
                "stderr_tail": log.stderr_tail,
                "created_at": _iso_utc(log.created_at),
            }
            for log in logs
        ],
    }


@router.post("/failed/{media_id}/retry")
async def retry_failed(media_id: int, request: Request) -> dict[str, Any]:
    session_factory = request.app.state.session_factory
    event_bus = request.app.state.event_bus
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            raise HTTPException(status_code=404, detail="Media file not found")
        if media.status == FileStatus.ENCODE_FAILED.value or (
            media.status == FileStatus.PERMANENTLY_FAILED.value and media.probe_metadata_json
        ):
            media.status = FileStatus.ENCODE_PENDING.value
            media.encode_retries = 0
        else:
            media.status = FileStatus.HEALTH_PENDING.value
            media.health_retries = 0
        media.next_retry_at = None
        media.last_error = None
        media.bumped_at = None
        await session.commit()
        serialized = _serialize_media(media)

    await event_bus.publish("queue_updated", {"media_file_id": media_id})
    return {"item": serialized}


@router.post("/history/{media_file_id}/reprocess")
async def reprocess_history_item(media_file_id: int, request: Request) -> dict[str, Any]:
    """Move a processed file back to ingress and restart its health check."""
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        media = await session.get(MediaFile, media_file_id)
        if media is None:
            raise HTTPException(status_code=404, detail="Media file not found")
        if media.status not in REPROCESSABLE_STATUSES:
            raise HTTPException(
                status_code=409,
                detail=f"Item with status {media.status!r} cannot be reprocessed",
            )

    try:
        updated = await reprocess_media_file(
            media_file_id,
            request.app.state.config,
            session_factory,
            request.app.state.event_bus,
        )
    except (OSError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if updated is None:
        raise HTTPException(status_code=409, detail="Item cannot be reprocessed")
    return {"item": _serialize_media(updated)}


@router.post("/history/reprocess-skipped")
async def reprocess_skipped_history(request: Request) -> dict[str, Any]:
    """Move every skipped file back to ingress and restart its health check."""
    reprocessed, failed = await reprocess_skipped_media_files(
        request.app.state.config,
        request.app.state.session_factory,
        request.app.state.event_bus,
    )
    return {
        "reprocessed_count": len(reprocessed),
        "failed_count": len(failed),
        "items": [_serialize_media(media) for media in reprocessed],
        "failed": failed,
    }


@router.post("/failed/{media_id}/ignore")
async def ignore_failed(media_id: int, request: Request) -> dict[str, Any]:
    session_factory = request.app.state.session_factory
    event_bus = request.app.state.event_bus
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            raise HTTPException(status_code=404, detail="Media file not found")
        media.status = FileStatus.IGNORED.value
        media.next_retry_at = None
        await session.commit()
        serialized = _serialize_media(media)

    await event_bus.publish("queue_updated", {"media_file_id": media_id})
    return {"item": serialized}


@router.get("/history")
async def get_history(
    request: Request,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        items = (
            await session.execute(
                select(EncodeHistory)
                .order_by(EncodeHistory.completed_at.desc())
                .limit(limit)
                .offset(offset)
            )
        ).scalars().all()
        total = (
            await session.execute(select(func.count(EncodeHistory.id)))
        ).scalar_one()
        by_library_rows = (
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

    return {
        "total": total,
        "by_library": [
            {
                "library_name": row[0],
                "count": int(row[1]),
                "original_bytes": int(row[2]),
                "saved_bytes": int(row[3]),
            }
            for row in by_library_rows
        ],
        "items": [
            {
                "id": h.id,
                "media_file_id": h.media_file_id,
                "library_name": h.library_name,
                "original_path": h.original_path,
                "output_path": h.output_path,
                "video_profile": h.video_profile,
                "original_size_bytes": h.original_size_bytes,
                "new_size_bytes": h.new_size_bytes,
                "space_saved_bytes": h.space_saved_bytes,
                "duration_seconds": round(h.duration_seconds, 2),
                "encoder_used": h.encoder_used,
                "outcome": h.outcome,
                "completed_at": _iso_utc(h.completed_at),
            }
            for h in items
        ],
    }


@router.post("/scan")
async def trigger_scan(request: Request) -> dict[str, str]:
    scheduler = request.app.state.scheduler
    scheduler.trigger_scan_now()
    return {"status": "scan_triggered"}


@router.websocket("/ws")
async def websocket_events(websocket: WebSocket) -> None:
    await websocket.accept()
    event_bus = websocket.app.state.event_bus
    try:
        async for message in event_bus.subscribe():
            await websocket.send_json(message)
    except WebSocketDisconnect:
        return
