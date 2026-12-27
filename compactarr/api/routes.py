"""REST and WebSocket endpoints for Compactarr."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import ValidationError
from sqlalchemy import func, select

from compactarr.arr import ArrError, test_arr_connection
from compactarr.config import AppConfig, ConfigValidationError, startup_validate
from compactarr.db.models import ArrRootFolder, EncodeHistory, FileStatus, JobLog, MediaFile
from compactarr.libraries import reconcile_library_records
from compactarr.logs import LOG_CATEGORIES, LOG_CATEGORY_LABELS
from compactarr.pipeline.redownload import remove_and_redownload_media
from compactarr.pipeline.reprocess import (
    REPROCESSABLE_STATUSES,
    reprocess_media_file,
    reprocess_skipped_media_files,
)
from compactarr.settings import merge_settings_payload, redacted_settings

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
        "cancelled": bool(m.cancelled),
        "updated_at": _iso_utc(m.updated_at),
    }


@router.get("/health")
async def get_health(request: Request) -> dict[str, Any]:
    scheduler = request.app.state.scheduler
    config = request.app.state.config
    return {
        "status": "ok",
        "pause_state": scheduler.pause_state,
        "libraries": [lib.name for lib in request.app.state.library_registry.list()],
        "library_errors": request.app.state.library_registry.errors,
        "workers": {
            "health_cpu": {
                "active": scheduler.active_cpu_health,
                "max": scheduler.max_cpu_health,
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
        "pause_state": scheduler.pause_state,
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


CANCELLABLE_QUEUE_STATUSES = {
    FileStatus.FILE_PENDING.value,
    FileStatus.HEALTH_PENDING.value,
    FileStatus.HEALTH_CHECKING.value,
    FileStatus.ENCODE_PENDING.value,
    FileStatus.ENCODING.value,
}

ACTIVE_QUEUE_STATUSES = {
    FileStatus.HEALTH_CHECKING.value,
    FileStatus.ENCODING.value,
}

ENCODE_STAGE_STATUSES = {
    FileStatus.ENCODE_PENDING.value,
    FileStatus.ENCODING.value,
}


async def cancel_media_job(
    media_id: int,
    scheduler: Any,
    session_factory: Any,
    event_bus: Any,
) -> MediaFile | None:
    """Cancel a queued or running health check / encode and move it to Failed.

    Returns ``None`` if the item does not exist. Raises ``ValueError`` if the
    item is not in a cancellable queue status.
    """
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            return None
        if media.status not in CANCELLABLE_QUEUE_STATUSES:
            raise ValueError(f"Only queued or active items can be cancelled (status={media.status})")
        is_active = media.status in ACTIVE_QUEUE_STATUSES

    if is_active:
        await scheduler.cancel_job(media_id)

    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            return None
        # Do not clobber a job that finished while cancellation was requested.
        if media.status in CANCELLABLE_QUEUE_STATUSES:
            if media.status in ENCODE_STAGE_STATUSES:
                media.status = FileStatus.ENCODE_FAILED.value
            else:
                media.status = FileStatus.HEALTH_FAILED.value
            media.next_retry_at = None
            media.bumped_at = None
            media.cancelled = True
            media.last_error = "Cancelled by user"
            await session.commit()
        updated = media

    await event_bus.publish("queue_updated", {"media_file_id": media_id})
    return updated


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


@router.post("/queues/{media_id}/cancel")
async def cancel_queue_item(media_id: int, request: Request) -> dict[str, Any]:
    try:
        updated = await cancel_media_job(
            media_id,
            request.app.state.scheduler,
            request.app.state.session_factory,
            request.app.state.event_bus,
        )
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if updated is None:
        raise HTTPException(status_code=404, detail="Media file not found")
    return {"item": _serialize_media(updated)}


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
            request.app.state.library_registry,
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
        request.app.state.library_registry,
        request.app.state.session_factory,
        request.app.state.event_bus,
    )
    return {
        "reprocessed_count": len(reprocessed),
        "failed_count": len(failed),
        "items": [_serialize_media(media) for media in reprocessed],
        "failed": failed,
    }


@router.post("/failed/{media_id}/remove-redownload")
async def remove_redownload_failed(media_id: int, request: Request) -> dict[str, Any]:
    """Blocklist the old release and let it be downloaded again (deleting it if configured)."""
    try:
        result = await remove_and_redownload_media(
            media_id,
            request.app.state.config,
            request.app.state.library_registry,
            request.app.state.session_factory,
        )
    except (OSError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    await request.app.state.event_bus.publish("queue_updated", {"media_file_id": media_id})
    return {"deleted": result["deleted"], "media_file_id": media_id}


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


def _validation_detail(exc: ValidationError) -> list[str]:
    details: list[str] = []
    for err in exc.errors():
        loc = ".".join(str(part) for part in err.get("loc", ()))
        details.append(f"{loc}: {err.get('msg', 'invalid value')}" if loc else err.get("msg", "invalid value"))
    return details


async def _activate_config(request: Request, old_config: AppConfig, new_config: AppConfig) -> None:
    """Validate, persist, and reload a settings mutation while holding the settings lock."""
    # Prevent removing video profiles still referenced by queued or retryable rows.
    old_video = {profile.name for profile in old_config.video_profile}
    new_video = {profile.name for profile in new_config.video_profile}
    removed_video = old_video - new_video
    if removed_video:
        active_statuses = [
            status.value
            for status in FileStatus
            if status
            not in {
                FileStatus.COMPLETED,
                FileStatus.SKIPPED_COMPLIANT,
                FileStatus.IGNORED,
            }
        ]
        async with request.app.state.session_factory() as session:
            used = set(
                (
                    await session.execute(
                        select(MediaFile.matched_video_profile).where(
                            MediaFile.matched_video_profile.in_(removed_video),
                            MediaFile.status.in_(active_statuses),
                        )
                    )
                )
                .scalars()
                .all()
            )
        if used:
            raise HTTPException(
                status_code=422,
                detail=[
                    "Cannot remove video profiles still referenced by queued files: "
                    + ", ".join(sorted(name for name in used if name))
                ],
            )

    if request.app.state.validate_environment:
        try:
            startup_validate(new_config)
        except ConfigValidationError as exc:
            raise HTTPException(status_code=422, detail=[str(exc)]) from exc

    await request.app.state.settings_service.save(request.app.state.session_factory, new_config)
    request.app.state.config = new_config
    request.app.state.environment_error = None
    request.app.state.settings_revision += 1
    registry = request.app.state.library_registry
    scheduler = request.app.state.scheduler
    scheduler.reload_config(new_config)
    log_service = getattr(request.app.state, "log_service", None)
    if log_service is not None:
        log_service.reload_config(new_config)
    registry.update_config(new_config)
    await registry.refresh()
    if registry.libraries:
        await reconcile_library_records(registry, request.app.state.session_factory)
    await request.app.state.event_bus.publish(
        "settings_updated", {"libraries": [lib.name for lib in registry.list()]}
    )


def _validated_config(raw: dict[str, Any]) -> AppConfig:
    try:
        return AppConfig.model_validate(raw)
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=_validation_detail(exc)) from exc


@router.get("/settings")
async def get_settings(request: Request) -> dict[str, Any]:
    config: AppConfig = request.app.state.config
    registry = request.app.state.library_registry
    async with request.app.state.session_factory() as session:
        root_rows = (await session.execute(select(ArrRootFolder))).scalars().all()
    return {
        "settings": redacted_settings(config),
        "revision": request.app.state.settings_revision,
        "bootstrap": {
            "host": request.app.state.bootstrap_host,
            "port": request.app.state.bootstrap_port,
            "db_path": request.app.state.db_path,
        },
        "warnings": list(request.app.state.settings_service.warnings),
        "environment_error": request.app.state.environment_error,
        "libraries": [
            {
                "name": lib.name,
                "kind": lib.kind,
                "instance_name": lib.instance_name,
                "remote_root": lib.remote_root,
                "local_root": str(lib.local_root),
            }
            for lib in registry.list()
        ],
        "library_errors": registry.errors,
        "last_sync_error": registry.last_sync_error,
        "discovered_roots": [
            {"kind": row.kind, "instance_name": row.instance_name, "remote_path": row.remote_path}
            for row in root_rows
        ],
    }


@router.put("/settings")
async def put_settings(request: Request, payload: dict[str, Any]) -> dict[str, Any]:
    raw = payload.get("settings") if isinstance(payload.get("settings"), dict) else payload
    async with request.app.state.settings_lock:
        old_config: AppConfig = request.app.state.config
        merged = merge_settings_payload(raw, old_config)
        new_config = _validated_config(merged)
        await _activate_config(request, old_config, new_config)
        return await get_settings(request)


@router.put("/settings/general")
async def put_general_settings(request: Request, payload: dict[str, Any]) -> dict[str, Any]:
    async with request.app.state.settings_lock:
        old_config: AppConfig = request.app.state.config
        raw = old_config.model_dump(mode="json", by_alias=True)
        raw["general"] = payload
        new_config = _validated_config(raw)
        await _activate_config(request, old_config, new_config)
        return await get_settings(request)


@router.put("/settings/hardware")
async def put_hardware_settings(request: Request, payload: dict[str, Any]) -> dict[str, Any]:
    async with request.app.state.settings_lock:
        old_config: AppConfig = request.app.state.config
        raw = old_config.model_dump(mode="json", by_alias=True)
        raw["hardware-accel"] = payload
        new_config = _validated_config(raw)
        await _activate_config(request, old_config, new_config)
        return await get_settings(request)


PROFILE_KEYS = {
    "video": "video-profile",
    "audio": "audio-profile",
    "subtitle": "subtitle-profile",
}


@router.post("/settings/profiles/{profile_type}")
async def add_profile(
    profile_type: str, request: Request, payload: dict[str, Any]
) -> dict[str, Any]:
    key = PROFILE_KEYS.get(profile_type)
    if key is None:
        raise HTTPException(status_code=404, detail=["Unknown profile type"])
    async with request.app.state.settings_lock:
        old_config: AppConfig = request.app.state.config
        raw = old_config.model_dump(mode="json", by_alias=True)
        entries = list(raw.get(key) or [])
        if any(item.get("name") == payload.get("name") for item in entries):
            raise HTTPException(status_code=422, detail=["A profile with that name already exists"])
        entries.append(payload)
        raw[key] = entries
        new_config = _validated_config(raw)
        await _activate_config(request, old_config, new_config)
        return await get_settings(request)


@router.delete("/settings/profiles/{profile_type}/{name}")
async def remove_profile(profile_type: str, name: str, request: Request) -> dict[str, Any]:
    key = PROFILE_KEYS.get(profile_type)
    if key is None:
        raise HTTPException(status_code=404, detail=["Unknown profile type"])
    async with request.app.state.settings_lock:
        old_config: AppConfig = request.app.state.config
        raw = old_config.model_dump(mode="json", by_alias=True)
        entries = list(raw.get(key) or [])
        remaining = [item for item in entries if item.get("name") != name]
        if len(remaining) == len(entries):
            raise HTTPException(status_code=404, detail=["Profile not found"])
        raw[key] = remaining
        new_config = _validated_config(raw)
        await _activate_config(request, old_config, new_config)
        return await get_settings(request)


@router.put("/settings/arr/{kind}")
async def put_arr_settings(kind: str, request: Request, payload: dict[str, Any]) -> dict[str, Any]:
    if kind not in {"sonarr", "radarr"}:
        raise HTTPException(status_code=404, detail=["Unknown arr type"])
    async with request.app.state.settings_lock:
        old_config: AppConfig = request.app.state.config
        raw = old_config.model_dump(mode="json", by_alias=True)
        existing = (raw.get(kind) or [{}])[0]
        api_key = str(payload.get("api_key") or payload.get("api-key") or "").strip()
        if not api_key:
            api_key = str(existing.get("api-key") or "").strip()
        if not api_key:
            raise HTTPException(status_code=422, detail=["API key is required"])
        entry: dict[str, Any] = {
            "name": existing.get("name") or kind,
            "url": str(payload.get("url", existing.get("url", ""))).strip(),
            "api-key": api_key,
        }
        if "configured_roots" in payload:
            entry["configured-roots"] = payload["configured_roots"]
        elif existing.get("configured-roots"):
            entry["configured-roots"] = existing["configured-roots"]
        # A v0.4 instance with defaults keeps them until the operator saves roots.
        elif existing.get("profile"):
            entry["profile"] = existing["profile"]
            entry["path-mappings"] = existing.get("path-mappings", [])
            entry["root-folders"] = existing.get("root-folders", [])
        else:
            entry["configured-roots"] = []
        raw[kind] = [entry]
        new_config = _validated_config(raw)
        await _activate_config(request, old_config, new_config)
        return await get_settings(request)


@router.post("/settings/test-connection")
async def test_connection(request: Request, payload: dict[str, Any]) -> dict[str, Any]:
    kind = str(payload.get("kind", "")).strip().lower()
    if kind not in {"sonarr", "radarr"}:
        raise HTTPException(status_code=422, detail=["kind must be 'sonarr' or 'radarr'"])
    url = str(payload.get("url", "")).strip()
    api_key = str(payload.get("api_key") or payload.get("api-key") or "").strip()
    if not api_key:
        match_name = payload.get("original_name") or payload.get("name")
        instances = request.app.state.config.sonarr if kind == "sonarr" else request.app.state.config.radarr
        existing = (
            request.app.state.config.get_arr_instance(kind, str(match_name))
            if match_name
            else (instances[0] if instances else None)
        )
        if existing is not None:
            api_key = existing.api_key
    if not url or not api_key:
        raise HTTPException(status_code=422, detail=["url and api_key are required"])
    try:
        roots = await test_arr_connection(
            kind,
            url,
            api_key,
            transport=request.app.state.arr_transport,
        )
    except ArrError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {
        "root_folders": [
            {"id": item.get("id"), "path": item.get("path"), "accessible": item.get("accessible")}
            for item in roots
        ]
    }


@router.get("/filesystem")
async def browse_filesystem(
    request: Request, path: str | None = None, mode: str = "dirs"
) -> dict[str, Any]:
    """Server-side path chooser for container paths (not the browser's computer)."""
    from pathlib import Path as _Path

    target = _Path(path or str(_Path.home())).expanduser()
    try:
        resolved = target.resolve(strict=True)
    except OSError as exc:
        raise HTTPException(status_code=400, detail=[f"Path is not accessible: {exc}"]) from exc
    if not resolved.is_dir():
        resolved = resolved.parent
    try:
        entries = []
        for child in sorted(resolved.iterdir(), key=lambda item: item.name.lower()):
            if child.name.startswith("."):
                continue
            try:
                is_dir = child.is_dir()
            except OSError:
                continue
            if is_dir or mode == "files":
                entries.append({"name": child.name, "path": str(child), "is_dir": is_dir})
    except OSError as exc:
        raise HTTPException(status_code=400, detail=[f"Cannot read directory: {exc}"]) from exc
    return {
        "path": str(resolved),
        "parent": str(resolved.parent) if resolved.parent != resolved else None,
        "entries": entries,
    }


@router.post("/scan")
async def trigger_scan(request: Request) -> dict[str, str]:
    scheduler = request.app.state.scheduler
    scheduler.trigger_scan_now()
    return {"status": "scan_triggered"}


@router.post("/pause")
async def pause_all(request: Request) -> dict[str, str]:
    scheduler = request.app.state.scheduler
    await scheduler.pause_now()
    return {"pause_state": scheduler.pause_state}


@router.post("/pause-after-current")
async def pause_after_current(request: Request) -> dict[str, str]:
    scheduler = request.app.state.scheduler
    await scheduler.pause_after_current()
    return {"pause_state": scheduler.pause_state}


@router.post("/resume")
async def resume(request: Request) -> dict[str, str]:
    scheduler = request.app.state.scheduler
    await scheduler.resume()
    return {"pause_state": scheduler.pause_state}


def _validate_log_category(category: str) -> str:
    if category not in LOG_CATEGORIES:
        raise HTTPException(status_code=404, detail=f"Unknown log category {category!r}")
    return category


@router.get("/logs")
async def list_logs(request: Request) -> dict[str, Any]:
    service = request.app.state.log_service
    categories: dict[str, Any] = {}
    for category in LOG_CATEGORIES:
        categories[category] = {
            "label": LOG_CATEGORY_LABELS[category],
            "settings": service.effective(category).model_dump(by_alias=True),
            "files": [
                {
                    "name": entry["name"],
                    "size_bytes": entry["size_bytes"],
                    "size_human": entry["size_human"],
                    "modified_at": _iso_utc(entry["modified_at"]),
                    "compressed": entry["compressed"],
                }
                for entry in service.list_files(category)
            ],
        }
    return {"categories": categories}


@router.post("/logs/{category}/generate")
async def generate_log(request: Request, category: str) -> FileResponse:
    _validate_log_category(category)
    path = await request.app.state.log_service.generate(category)
    return FileResponse(path, filename=path.name)


@router.get("/logs/{category}/files/{filename}")
async def download_log(request: Request, category: str, filename: str) -> FileResponse:
    _validate_log_category(category)
    path = request.app.state.log_service.resolve_download(category, filename)
    if path is None:
        raise HTTPException(status_code=404, detail="Log file not found")
    return FileResponse(path, filename=path.name)


@router.websocket("/ws/logs")
async def websocket_logs(
    websocket: WebSocket, category: str = Query(default="main")
) -> None:
    await websocket.accept()
    if category not in LOG_CATEGORIES:
        await websocket.close(code=1008)
        return
    service = websocket.app.state.log_service
    queue = service.subscribe(category)

    async def send_events() -> None:
        try:
            await websocket.send_json(
                {
                    "type": "snapshot",
                    "payload": {
                        "category": category,
                        "lines": service.read_tail(category),
                    },
                }
            )
            while True:
                line = await queue.get()
                await websocket.send_json(
                    {
                        "type": "log_line",
                        "payload": {"category": category, "line": line},
                    }
                )
        except (WebSocketDisconnect, RuntimeError):
            return

    async def watch_disconnect() -> None:
        try:
            while True:
                message = await websocket.receive()
                if message.get("type") == "websocket.disconnect":
                    return
        except (WebSocketDisconnect, RuntimeError):
            return

    send_task = asyncio.create_task(send_events())
    disconnect_task = asyncio.create_task(watch_disconnect())
    try:
        await asyncio.wait(
            {send_task, disconnect_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
    finally:
        service.unsubscribe(category, queue)
        send_task.cancel()
        disconnect_task.cancel()
        await asyncio.gather(send_task, disconnect_task, return_exceptions=True)


@router.websocket("/ws")
async def websocket_events(websocket: WebSocket) -> None:
    await websocket.accept()
    event_bus = websocket.app.state.event_bus

    async def send_events() -> None:
        try:
            async for message in event_bus.subscribe():
                await websocket.send_json(message)
        except (WebSocketDisconnect, RuntimeError):
            return

    async def watch_disconnect() -> None:
        # The browser never sends application messages, but receiving here is
        # what surfaces client disconnects and server-shutdown disconnects
        # while the send loop below is idle waiting for the next event.
        try:
            while True:
                message = await websocket.receive()
                if message.get("type") == "websocket.disconnect":
                    return
        except (WebSocketDisconnect, RuntimeError):
            return

    send_task = asyncio.create_task(send_events())
    disconnect_task = asyncio.create_task(watch_disconnect())
    try:
        await asyncio.wait(
            {send_task, disconnect_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
    finally:
        for task in (send_task, disconnect_task):
            task.cancel()
        await asyncio.gather(send_task, disconnect_task, return_exceptions=True)
