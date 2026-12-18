"""Integration tests for FastAPI REST & WebSocket endpoints."""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from compactarr.config import AppConfig, ConfigValidationError
from compactarr.db.models import EncodeHistory, FileStatus, JobLog, MediaFile
from compactarr.main import create_app


def _test_config(import_path: Path | None = None, export_path: Path | None = None) -> AppConfig:
    library: dict[str, object] = {
        "name": "tv",
        "profile": {"vid": "v1", "snd": "s1", "sub": "sub1"},
    }
    if import_path is not None and export_path is not None:
        library["import-path"] = str(import_path)
        library["export-path"] = str(export_path)
    else:
        library["path"] = "/tmp"

    return AppConfig.model_validate(
        {
            "library": [library],
            "video-profile": [
                {
                    "name": "v1",
                    "max-height": 1080,
                    "max-width": 1920,
                    "target-kbps": 3000,
                    "kbps-type": "vbr",
                    "framerate": 24,
                    "vid-codec": "hevc",
                    "vid-ext": "mkv",
                }
            ],
            "audio-profile": [{"name": "s1"}],
            "subtitle-profile": [{"name": "sub1"}],
        }
    )


async def test_api_dashboard_failed_and_history():
    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        async with app.state.session_factory() as session:
            failed_item = MediaFile(
                library_name="tv",
                file_path="/tmp/bad.mkv",
                file_size=1024,
                mtime_ns=123,
                status=FileStatus.PERMANENTLY_FAILED.value,
                health_retries=2,
                last_error="corrupt header",
            )
            done_item = MediaFile(
                library_name="tv",
                file_path="/tmp/good.mkv",
                file_size=500,
                mtime_ns=456,
                status=FileStatus.COMPLETED.value,
                matched_video_profile="v1",
            )
            session.add_all([failed_item, done_item])
            await session.flush()

            session.add(
                JobLog(
                    media_file_id=failed_item.id,
                    stage="health_check",
                    command="HandBrakeCLI --scan -i /tmp/bad.mkv",
                    exit_code=1,
                    stderr_tail="No title found",
                )
            )
            session.add(
                EncodeHistory(
                    media_file_id=done_item.id,
                    library_name="tv",
                    original_path="/tmp/good.avi",
                    output_path="/tmp/good.mkv",
                    video_profile="v1",
                    original_size_bytes=2000,
                    new_size_bytes=500,
                    space_saved_bytes=1500,
                    duration_seconds=4.2,
                    encoder_used="libx265",
                )
            )
            await session.commit()
            failed_id = failed_item.id

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            health = await client.get("/api/health")
            assert health.status_code == 200
            assert health.json()["status"] == "ok"

            root_health = await client.get("/health")
            assert root_health.status_code == 200
            assert root_health.json()["status"] == "ok"

            dash = await client.get("/api/dashboard")
            assert dash.status_code == 200
            assert dash.json()["stats"]["total_saved_bytes"] == 1500

            failed_res = await client.get("/api/failed")
            assert failed_res.status_code == 200
            assert failed_res.json()["total"] == 1
            assert failed_res.json()["items"][0]["updated_at"].endswith("Z")

            logs_res = await client.get(f"/api/failed/{failed_id}/logs")
            assert logs_res.status_code == 200
            assert logs_res.json()["logs"][0]["exit_code"] == 1

            retry_res = await client.post(f"/api/failed/{failed_id}/retry")
            assert retry_res.status_code == 200
            assert retry_res.json()["item"]["status"] == "health_pending"

            hist_res = await client.get("/api/history")
            assert hist_res.status_code == 200
            assert hist_res.json()["total"] == 1

            # Server-rendered Jinja2 UI pages (including pagination params)
            for page in (
                "/",
                "/queues?encode_page=1&health_page=1",
                "/failed?encode_page=1&health_page=1",
                f"/failed/{failed_id}/logs",
                "/history?page=1",
            ):
                res = await client.get(page)
                assert res.status_code == 200
                assert "Compactarr" in res.text


async def test_bump_queue_item_moves_waiting_item_to_top():
    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        async with app.state.session_factory() as session:
            first = MediaFile(
                library_name="tv",
                file_path="/tmp/a.mkv",
                file_size=100,
                mtime_ns=1,
                status=FileStatus.ENCODE_PENDING.value,
                created_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
            second = MediaFile(
                library_name="tv",
                file_path="/tmp/b.mkv",
                file_size=100,
                mtime_ns=2,
                status=FileStatus.ENCODE_PENDING.value,
                created_at=datetime(2026, 1, 2, tzinfo=UTC),
            )
            health_first = MediaFile(
                library_name="tv",
                file_path="/tmp/c.mkv",
                file_size=100,
                mtime_ns=3,
                status=FileStatus.HEALTH_PENDING.value,
                created_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
            health_second = MediaFile(
                library_name="tv",
                file_path="/tmp/d.mkv",
                file_size=100,
                mtime_ns=4,
                status=FileStatus.HEALTH_PENDING.value,
                created_at=datetime(2026, 1, 2, tzinfo=UTC),
            )
            active = MediaFile(
                library_name="tv",
                file_path="/tmp/e.mkv",
                file_size=100,
                mtime_ns=5,
                status=FileStatus.ENCODING.value,
                created_at=datetime(2026, 1, 3, tzinfo=UTC),
            )
            session.add_all([first, second, health_first, health_second, active])
            await session.commit()
            first_id = first.id
            second_id = second.id
            health_first_id = health_first.id
            health_second_id = health_second.id
            active_id = active.id

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            res = await client.post(f"/api/queues/{second_id}/bump")
            assert res.status_code == 200
            assert res.json()["item"]["id"] == second_id

            res = await client.post(f"/api/queues/{health_second_id}/bump")
            assert res.status_code == 200

            res = await client.post(f"/api/queues/{active_id}/bump")
            assert res.status_code == 409

            queues = await client.get("/api/queues")
            assert queues.status_code == 200
            items = queues.json()["items"]
            encode_ids = [i["id"] for i in items if i["status"] == "encode_pending"]
            health_ids = [i["id"] for i in items if i["status"] == "health_pending"]
            assert encode_ids[:2] == [second_id, first_id]
            assert health_ids[:2] == [health_second_id, health_first_id]

            ui = await client.post(
                f"/ui/queues/{second_id}/bump?encode_page=1&health_page=2",
                follow_redirects=False,
            )
            assert ui.status_code == 303
            assert ui.headers["location"] == "/queues?encode_page=1&health_page=2"

            page = await client.get("/queues?encode_page=1&health_page=1")
            assert page.status_code == 200
            assert "Bump" in page.text


async def test_reprocess_moves_export_file_back_to_ingress(tmp_path: Path):
    ingress = tmp_path / "ingress"
    egress = tmp_path / "egress"
    ingress.mkdir()
    egress.mkdir()
    source = egress / "show.mkv"
    source.write_bytes(b"processed file")
    destination = ingress / "show.mkv"
    destination.write_bytes(b"stale file")

    app = create_app(
        config=_test_config(ingress, egress),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        async with app.state.session_factory() as session:
            media = MediaFile(
                library_name="tv",
                file_path=str(source),
                file_size=source.stat().st_size,
                mtime_ns=source.stat().st_mtime_ns,
                status=FileStatus.SKIPPED_COMPLIANT.value,
            )
            session.add(media)
            await session.flush()
            session.add(
                EncodeHistory(
                    media_file_id=media.id,
                    library_name="tv",
                    original_path=str(source),
                    output_path=str(source),
                    video_profile="v1",
                    original_size_bytes=source.stat().st_size,
                    new_size_bytes=source.stat().st_size,
                    space_saved_bytes=0,
                    duration_seconds=0.0,
                    encoder_used="skipped",
                    outcome="skipped",
                )
            )
            await session.commit()
            media_id = media.id

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            res = await client.post(f"/api/history/{media_id}/reprocess")
            assert res.status_code == 200
            item = res.json()["item"]
            assert item["status"] == FileStatus.HEALTH_PENDING.value
            assert item["file_path"] == str(destination)

            assert not source.exists()
            assert destination.read_bytes() == b"processed file"

            page = await client.get("/history?page=1")
            assert page.status_code == 200
            assert "Reprocess" in page.text
            assert "Reprocess Skipped" in page.text

            ui = await client.post(
                f"/ui/history/{media_id}/reprocess?page=2",
                follow_redirects=False,
            )
            assert ui.status_code == 303
            assert ui.headers["location"] == "/history?page=2"


async def test_app_startup_rejects_invalid_db_parent(tmp_path: Path):
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory", encoding="utf-8")
    app = create_app(
        config=_test_config(),
        db_path=blocker / "compactarr.db",
        start_scheduler=False,
        validate_environment=False,
    )
    with pytest.raises(ConfigValidationError, match="Database path is not readable/writable"):
        async with app.router.lifespan_context(app):
            pass


async def test_reprocess_skipped_bulk_moves_all_skipped_files(tmp_path: Path):
    ingress = tmp_path / "ingress"
    egress = tmp_path / "egress"
    ingress.mkdir()
    egress.mkdir()
    first_source = egress / "first.mkv"
    first_source.write_bytes(b"first skipped")
    first_destination = ingress / "first.mkv"
    first_destination.write_bytes(b"stale ingress")
    second_source = egress / "second.mkv"
    second_source.write_bytes(b"second skipped")
    completed_source = egress / "done.mkv"
    completed_source.write_bytes(b"completed")

    app = create_app(
        config=_test_config(ingress, egress),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        async with app.state.session_factory() as session:
            first = MediaFile(
                library_name="tv",
                file_path=str(first_source),
                file_size=first_source.stat().st_size,
                mtime_ns=first_source.stat().st_mtime_ns,
                status=FileStatus.SKIPPED_COMPLIANT.value,
            )
            second = MediaFile(
                library_name="tv",
                file_path=str(second_source),
                file_size=second_source.stat().st_size,
                mtime_ns=second_source.stat().st_mtime_ns,
                status=FileStatus.SKIPPED_COMPLIANT.value,
            )
            missing = MediaFile(
                library_name="tv",
                file_path=str(egress / "missing.mkv"),
                file_size=100,
                mtime_ns=1,
                status=FileStatus.SKIPPED_COMPLIANT.value,
            )
            completed = MediaFile(
                library_name="tv",
                file_path=str(completed_source),
                file_size=completed_source.stat().st_size,
                mtime_ns=completed_source.stat().st_mtime_ns,
                status=FileStatus.COMPLETED.value,
            )
            session.add_all([first, second, missing, completed])
            await session.commit()
            first_id = first.id
            second_id = second.id
            missing_id = missing.id
            completed_id = completed.id

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            res = await client.post("/api/history/reprocess-skipped")
            assert res.status_code == 200
            body = res.json()
            assert body["reprocessed_count"] == 2
            assert body["failed_count"] == 1
            assert body["failed"][0]["media_file_id"] == missing_id
            assert {item["id"] for item in body["items"]} == {first_id, second_id}
            assert all(item["status"] == "health_pending" for item in body["items"])

            assert not first_source.exists()
            assert not second_source.exists()
            assert first_destination.read_bytes() == b"first skipped"
            assert (ingress / "second.mkv").read_bytes() == b"second skipped"
            assert completed_source.read_bytes() == b"completed"

            page = await client.get("/history?page=1")
            assert page.status_code == 200
            assert "Reprocess Skipped (1)" in page.text
            assert 'action="/ui/history/reprocess-skipped?page=1"' in page.text

            ui = await client.post(
                "/ui/history/reprocess-skipped?page=2",
                follow_redirects=False,
            )
            assert ui.status_code == 303
            assert ui.headers["location"] == "/history?page=2"

        async with app.state.session_factory() as session:
            rows = {
                media_id: await session.get(MediaFile, media_id)
                for media_id in (first_id, second_id, missing_id, completed_id)
            }
            assert rows[first_id] is not None
            assert rows[first_id].status == FileStatus.HEALTH_PENDING.value
            assert rows[first_id].file_path == str(first_destination)
            assert rows[second_id] is not None
            assert rows[second_id].status == FileStatus.HEALTH_PENDING.value
            assert rows[missing_id] is not None
            assert rows[missing_id].status == FileStatus.SKIPPED_COMPLIANT.value
            assert rows[completed_id] is not None
            assert rows[completed_id].status == FileStatus.COMPLETED.value
            assert rows[completed_id].file_path == str(completed_source)
