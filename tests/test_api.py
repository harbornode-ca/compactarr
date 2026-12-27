"""Integration tests for FastAPI REST, settings, and WebSocket endpoints."""

import asyncio
import re
from datetime import UTC, datetime
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from compactarr.config import AppConfig, ConfigValidationError, LibraryProfilesRef
from compactarr.db.models import EncodeHistory, FileStatus, JobLog, MediaFile
from compactarr.libraries import Library
from compactarr.main import create_app
from compactarr.pipeline.events import EventBus


def _test_config(library_root: Path | None = None) -> AppConfig:
    config_dict: dict[str, object] = {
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
    return AppConfig.model_validate(config_dict)


def _library(root: Path, name: str = "tv") -> Library:
    return Library(
        name=name,
        kind="radarr",
        instance_name="main",
        remote_root="/tv",
        local_root=root,
        profiles=LibraryProfilesRef(vid="v1", snd="s1", sub="sub1"),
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
                    command="ffprobe /tmp/bad.mkv",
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

            for page in (
                "/",
                "/queues/encode?page=1",
                "/queues/health?page=1",
                "/failed?encode_page=1&health_page=1",
                "/history?page=1",
                "/settings",
            ):
                res = await client.get(page)
                assert res.status_code == 200
                assert "Compactarr" in res.text

            legacy = await client.get("/queues", follow_redirects=False)
            assert legacy.status_code == 307
            assert legacy.headers["location"] == "/queues/encode"


async def test_event_bus_tracks_active_job_progress():
    bus = EventBus()
    await bus.publish(
        "encode_started",
        {"media_file_id": 1, "started_at": 100.0, "percent": 0.0, "file_name": "a.mkv"},
    )
    await bus.publish(
        "encode_progress",
        {"media_file_id": 1, "percent": 50.0, "encoder": "libx265"},
    )
    assert bus.active_progress[1]["started_at"] == 100.0
    assert bus.active_progress[1]["percent"] == 50.0
    assert bus.active_progress[1]["encoder"] == "libx265"
    await bus.publish("encode_finished", {"media_file_id": 1})
    assert bus.active_progress == {}

    await bus.publish(
        "health_started",
        {
            "media_file_id": 2,
            "started_at": 200.0,
            "file_name": "b.mkv",
            "library_name": "tv",
            "stage_label": "Starting",
        },
    )
    await bus.publish(
        "health_progress",
        {
            "media_file_id": 2,
            "stage_label": "Probing streams",
            "step": 2,
            "steps": 6,
            "percent": 33.3,
        },
    )
    assert bus.active_health[2]["started_at"] == 200.0
    assert bus.active_health[2]["stage_label"] == "Probing streams"
    assert bus.active_health[2]["step"] == 2
    await bus.publish("health_finished", {"media_file_id": 2})
    assert bus.active_health == {}


async def test_active_jobs_render_on_dashboard_and_queue_pages():
    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        event_bus = app.state.event_bus
        await event_bus.publish(
            "encode_started",
            {
                "media_file_id": 10,
                "file_name": "active-encode.mkv",
                "profile": "v1",
                "encoder": "",
                "percent": 0.0,
                "fps": "0",
                "speed": "0x",
                "bitrate": "—",
                "original_size_bytes": 1000,
                "projected_size_bytes": 500,
                "projected_savings_pct": 50.0,
                "started_at": 100.0,
                "use_gpu": False,
            },
        )
        await event_bus.publish(
            "health_started",
            {
                "media_file_id": 20,
                "file_name": "active-health.mkv",
                "library_name": "tv",
                "started_at": 200.0,
                "stage_label": "Starting",
                "step": 0,
                "steps": 0,
                "percent": 0.0,
            },
        )
        await event_bus.publish(
            "health_progress",
            {
                "media_file_id": 20,
                "stage_label": "Probing streams",
                "step": 3,
                "steps": 6,
                "percent": 50.0,
            },
        )

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            dashboard = await client.get("/")
            assert dashboard.status_code == 200
            assert "Active Encodes" in dashboard.text
            assert "active-encode.mkv" in dashboard.text
            assert "Active Health Checks" in dashboard.text
            assert "Probing streams" in dashboard.text
            assert "step 3/6" in dashboard.text
            assert "data-started-at" in dashboard.text
            assert 'id="health-workers-count" data-max=' in dashboard.text
            assert 'id="encode-workers-count" data-max=' in dashboard.text
            assert 'id="encode-cpu-workers" data-max=' in dashboard.text
            assert 'id="encode-gpu-workers" data-max=' in dashboard.text
            assert re.search(
                r'id="health-workers-count"[^>]*>\d+/\d+<', dashboard.text
            )
            assert re.search(
                r'id="encode-workers-count"[^>]*>\d+/\d+<', dashboard.text
            )
            assert re.search(
                r'id="encode-cpu-workers"[^>]*>\d+/\d+<', dashboard.text
            )
            assert re.search(
                r'id="encode-gpu-workers"[^>]*>\d+/\d+<', dashboard.text
            )
            assert "updateWorkerCards" in dashboard.text

            encodes = await client.get("/queues/encode")
            assert encodes.status_code == 200
            assert "Active Encodes" in encodes.text
            assert "active-encode.mkv" in encodes.text
            assert "Active Health Checks" not in encodes.text

            health = await client.get("/queues/health")
            assert health.status_code == 200
            assert "Active Health Checks" in health.text
            assert "Probing streams" in health.text
            assert "Active Encodes" not in health.text


async def test_failed_page_shows_redownload_button():
    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        async with app.state.session_factory() as session:
            encode_item = MediaFile(
                library_name="tv",
                file_path="/tmp/encode-bad.mkv",
                file_size=100,
                mtime_ns=1,
                status=FileStatus.ENCODE_FAILED.value,
                health_retries=5,
                encode_retries=2,
            )
            health_item = MediaFile(
                library_name="tv",
                file_path="/tmp/health-bad.mkv",
                file_size=100,
                mtime_ns=2,
                status=FileStatus.HEALTH_FAILED.value,
                health_retries=1,
                encode_retries=4,
            )
            cancelled_item = MediaFile(
                library_name="tv",
                file_path="/tmp/cancelled-bad.mkv",
                file_size=100,
                mtime_ns=3,
                status=FileStatus.ENCODE_FAILED.value,
                encode_retries=3,
                cancelled=True,
                last_error="Cancelled by user",
            )
            refresh_failed_item = MediaFile(
                library_name="tv",
                file_path="/tmp/refresh-failed.mkv",
                file_size=100,
                mtime_ns=4,
                status=FileStatus.COMPLETED.value,
                arr_refresh_error="notify failed",
            )
            session.add_all([encode_item, health_item, cancelled_item, refresh_failed_item])
            await session.commit()
            cancelled_id = cancelled_item.id

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            page = await client.get("/failed?encode_page=1&health_page=1")
            assert page.status_code == 200
            assert ">Redownload</button>" in page.text
            assert "Remove &amp; Redownload" not in page.text
            assert "Sonarr/Radarr Refresh Failures" not in page.text
            assert "notify failed" not in page.text
            # Retries column shows only the count for that table's stage.
            assert '<td class="mono">2</td>' in page.text
            assert '<td class="mono">1</td>' in page.text
            assert '<td class="mono">3</td>' in page.text
            assert "H:" not in page.text
            assert "E:" not in page.text
            # Only two statuses are shown; cancelled items offer Requeue.
            assert re.search(r'badge red">\s*Failed', page.text)
            assert re.search(r'badge amber">\s*Cancelled', page.text)
            assert ">Retry</button>" in page.text
            assert ">Requeue</button>" in page.text
            # Delete on redownload defaults on: destructive confirm wording.
            assert "Delete this file, blocklist this release" in page.text
            assert "will be kept and overwritten" not in page.text

            app.state.config.general.delete_on_redownload = False
            page = await client.get("/failed?encode_page=1&health_page=1")
            assert page.status_code == 200
            assert "Delete this file, blocklist this release" not in page.text
            assert "will be kept and overwritten when the new download arrives" in page.text

            # Requeue uses the retry endpoint and clears the cancelled flag
            # (no probe metadata -> back through the health check).
            requeue = await client.post(
                f"/ui/failed/{cancelled_id}/retry", follow_redirects=False
            )
            assert requeue.status_code == 303
            async with app.state.session_factory() as session:
                row = await session.get(MediaFile, cancelled_id)
                assert row.status == FileStatus.HEALTH_PENDING.value
                assert row.cancelled is False


async def test_cancel_buttons_on_active_cards_and_queue_rows():
    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        async with app.state.session_factory() as session:
            waiting_encode = MediaFile(
                library_name="tv",
                file_path="/tmp/waiting-encode.mkv",
                file_size=100,
                mtime_ns=1,
                status=FileStatus.ENCODE_PENDING.value,
            )
            waiting_health = MediaFile(
                library_name="tv",
                file_path="/tmp/waiting-health.mkv",
                file_size=100,
                mtime_ns=2,
                status=FileStatus.HEALTH_PENDING.value,
            )
            session.add_all([waiting_encode, waiting_health])
            await session.commit()
            waiting_encode_id = waiting_encode.id
            waiting_health_id = waiting_health.id

        bus = app.state.event_bus
        await bus.publish(
            "encode_started",
            {
                "media_file_id": 501,
                "file_name": "active-encode.mkv",
                "profile": "v1",
                "encoder": "libx265",
                "percent": 42.0,
                "fps": "30",
                "speed": "1.2x",
                "bitrate": "1000k",
                "started_at": 0,
                "use_gpu": True,
            },
        )
        await bus.publish(
            "health_started",
            {
                "media_file_id": 601,
                "file_name": "active-health.mkv",
                "library_name": "tv",
                "started_at": 0,
                "stage_label": "Probing streams",
                "step": 3,
                "steps": 6,
                "percent": 50.0,
            },
        )

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            dashboard = await client.get("/")
            assert dashboard.status_code == 200
            assert "/ui/queues/501/cancel?kind=dashboard&page=1" in dashboard.text
            assert "/ui/queues/601/cancel?kind=dashboard&page=1" in dashboard.text
            assert 'class="btn btn-danger">Cancel</button>' in dashboard.text
            assert "padding:0.2rem 0.55rem" not in dashboard.text
            assert "/static/active_jobs.js?v=2" in dashboard.text

            encodes = await client.get("/queues/encode")
            assert encodes.status_code == 200
            assert "/ui/queues/501/cancel?kind=encode&page=1" in encodes.text
            assert (
                f"/ui/queues/{waiting_encode_id}/cancel?kind=encode&page=1" in encodes.text
            )
            assert "/static/active_jobs.js?v=2" in encodes.text

            health = await client.get("/queues/health")
            assert health.status_code == 200
            assert "/ui/queues/601/cancel?kind=health&page=1" in health.text
            assert (
                f"/ui/queues/{waiting_health_id}/cancel?kind=health&page=1" in health.text
            )
            assert "/static/active_jobs.js?v=2" in health.text

            js = await client.get("/static/active_jobs.js")
            assert js.status_code == 200
            assert "function buildCancelForm" in js.text
            assert 'btn.className = "btn btn-danger"' in js.text
            assert "btn.style.cssText" not in js.text


async def test_pause_controls_api_ui_and_dashboard():
    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        scheduler = app.state.scheduler
        assert scheduler.pause_state == "running"

        async with app.state.session_factory() as session:
            encoding_item = MediaFile(
                library_name="tv",
                file_path="/tmp/encoding.mkv",
                file_size=100,
                mtime_ns=1,
                status=FileStatus.ENCODING.value,
            )
            checking_item = MediaFile(
                library_name="tv",
                file_path="/tmp/checking.mkv",
                file_size=100,
                mtime_ns=2,
                status=FileStatus.HEALTH_CHECKING.value,
            )
            session.add_all([encoding_item, checking_item])
            await session.commit()
            encoding_id = encoding_item.id
            checking_id = checking_item.id

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            dashboard = await client.get("/")
            assert dashboard.status_code == 200
            # One Pause button opening a popup; no state badge, no separate buttons.
            assert 'id="pause-btn"' in dashboard.text
            assert ">Pause</button>" in dashboard.text
            assert "pause-state-badge" not in dashboard.text
            assert "Pause Everything" not in dashboard.text
            assert 'id="pause-menu"' in dashboard.text
            assert ">Pause Now</button>" in dashboard.text
            assert "Pause After Current Encode" in dashboard.text
            assert "/ui/pause-after-current" in dashboard.text
            assert "Scan Libraries Now" in dashboard.text
            assert dashboard.text.index('id="pause-btn"') < dashboard.text.index(
                "Scan Libraries Now"
            )

            # No active jobs: pause-after-current pauses immediately.
            paused = await client.post("/api/pause-after-current")
            assert paused.status_code == 200
            assert paused.json()["pause_state"] == "paused"
            assert scheduler.pause_state == "paused"

            dash = await client.get("/api/dashboard")
            assert dash.json()["pause_state"] == "paused"
            health = await client.get("/api/health")
            assert health.json()["pause_state"] == "paused"

            dashboard = await client.get("/")
            # Paused: red button labelled Paused submits the resume form when clicked.
            assert 'class="btn btn-danger">Paused</button>' in dashboard.text
            assert 'action="/ui/resume" id="resume-form"' in dashboard.text
            assert 'id="scan-btn" disabled' in dashboard.text

            resumed = await client.post("/api/resume")
            assert resumed.status_code == 200
            assert resumed.json()["pause_state"] == "running"

            # pause_now cancels an active encode task and requeues it as pending.
            async def _sleep_forever() -> None:
                await asyncio.sleep(3600)

            task = asyncio.create_task(_sleep_forever())
            scheduler._track_job(task, scheduler._active_encode_tasks, encoding_id)
            scheduler.active_cpu_encodes = 1
            task2 = asyncio.create_task(_sleep_forever())
            scheduler._track_job(task2, scheduler._active_health_tasks, checking_id)
            scheduler.active_cpu_health = 1

            ui_paused = await client.post("/ui/pause")
            assert ui_paused.status_code == 303
            assert scheduler.pause_state == "paused"
            assert task.done() and task.cancelled()
            assert task2.done() and task2.cancelled()
            scheduler.active_cpu_encodes = 0
            scheduler.active_cpu_health = 0

            async with app.state.session_factory() as session:
                assert (await session.get(MediaFile, encoding_id)).status == (
                    FileStatus.ENCODE_PENDING.value
                )
                assert (await session.get(MediaFile, checking_id)).status == (
                    FileStatus.HEALTH_PENDING.value
                )

            ui_resumed = await client.post("/ui/resume")
            assert ui_resumed.status_code == 303
            assert scheduler.pause_state == "running"

            # With an encode active, pause-after-current drains until it finishes.
            scheduler.active_cpu_encodes = 1
            draining = await client.post("/api/pause-after-current")
            assert draining.json()["pause_state"] == "draining"
            dashboard = await client.get("/")
            assert ">Pausing…</button>" in dashboard.text

            scheduler.active_cpu_encodes = 0
            await scheduler._maybe_finish_draining()
            assert scheduler.pause_state == "paused"

            await scheduler.resume()
            assert scheduler.pause_state == "running"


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
                projected_size_bytes=2,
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
                f"/ui/queues/{second_id}/bump?kind=encode&page=1",
                follow_redirects=False,
            )
            assert ui.status_code == 303
            assert ui.headers["location"] == "/queues/encode?page=1"

            ui = await client.post(
                f"/ui/queues/{health_second_id}/bump?kind=health&page=2",
                follow_redirects=False,
            )
            assert ui.status_code == 303
            assert ui.headers["location"] == "/queues/health?page=2"

            page = await client.get("/queues/encode?page=1")
            assert page.status_code == 200
            assert "Bump" in page.text
            # Both queues are available from the top navigation under their new names.
            assert "/queues/health" in page.text
            assert "Encodes (2)" in page.text
            assert "Health Check Queue" not in page.text
            # Human-readable projected savings alongside the percentage.
            assert "98 B (98.0%)" in page.text
            # History-style projected savings summary card.
            assert "98 B projected" in page.text
            assert "1 queued file(s) · 98.0% reduction" in page.text

            health_page = await client.get("/queues/health?page=1")
            assert health_page.status_code == 200
            assert "Health Checks (2)" in health_page.text
            assert "/queues/encode" in health_page.text


async def test_api_docs_button_is_at_bottom_of_settings_page():
    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            dashboard = await client.get("/")
            assert dashboard.status_code == 200
            assert 'href="/docs"' not in dashboard.text

            settings = await client.get("/settings")
            assert settings.status_code == 200
            docs_link = '<a href="/docs" target="_blank" rel="noopener" class="btn btn-outline">API Docs</a>'
            assert docs_link in settings.text
            assert settings.text.index("Discovered Libraries") < settings.text.index(docs_link)


async def test_static_font_and_theme_toggle_are_served():
    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            page = await client.get("/history")
            assert page.status_code == 200
            assert 'id="theme-toggle"' in page.text
            assert "compactarr-theme" in page.text
            assert "min-width: 1000px;" in page.text
            assert "overflow-wrap: anywhere;" in page.text

            font = await client.get("/static/fonts/Jersey25-Regular.ttf")
            assert font.status_code == 200
            assert font.content


async def test_retry_routes_stale_probe_to_health_check():
    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        async with app.state.session_factory() as session:
            stale = MediaFile(
                library_name="tv",
                file_path="/tmp/stale.mkv",
                file_size=100,
                mtime_ns=1,
                status=FileStatus.ENCODE_FAILED.value,
                last_error="Source file changed during encoding; retry to reprocess",
            )
            probed = MediaFile(
                library_name="tv",
                file_path="/tmp/probed.mkv",
                file_size=100,
                mtime_ns=2,
                status=FileStatus.ENCODE_FAILED.value,
                probe_metadata_json="{}",
                matched_video_profile="v1",
            )
            session.add_all([stale, probed])
            await session.commit()
            stale_id = stale.id
            probed_id = probed.id

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            res = await client.post(f"/api/failed/{stale_id}/retry")
            assert res.status_code == 200
            assert res.json()["item"]["status"] == "health_pending"

            res = await client.post(f"/api/failed/{probed_id}/retry")
            assert res.status_code == 200
            assert res.json()["item"]["status"] == "encode_pending"


async def test_reprocess_resets_processed_file_in_place(tmp_path: Path):
    library_root = tmp_path / "library"
    library_root.mkdir()
    source = library_root / "show.mkv"
    source.write_bytes(b"processed file")

    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        app.state.library_registry.set_libraries([_library(library_root)])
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
            assert item["file_path"] == str(source)
            assert source.read_bytes() == b"processed file"

            page = await client.get("/history?page=1")
            assert page.status_code == 200
            assert "Reprocess" in page.text
            assert "Reprocess Skipped" in page.text
            assert '<th style="text-align:right;">Actions</th>' in page.text
            assert '<td style="text-align:right;white-space:nowrap;">' in page.text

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


async def test_reprocess_skipped_bulk_resets_in_place(tmp_path: Path):
    library_root = tmp_path / "library"
    library_root.mkdir()
    first_source = library_root / "first.mkv"
    first_source.write_bytes(b"first skipped")
    second_source = library_root / "second.mkv"
    second_source.write_bytes(b"second skipped")
    completed_source = library_root / "done.mkv"
    completed_source.write_bytes(b"completed")

    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        app.state.library_registry.set_libraries([_library(library_root)])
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
                file_path=str(library_root / "missing.mkv"),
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

            assert first_source.exists()
            assert second_source.exists()
            assert completed_source.exists()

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
            assert rows[first_id].file_path == str(first_source)
            assert rows[second_id] is not None
            assert rows[second_id].status == FileStatus.HEALTH_PENDING.value
            assert rows[missing_id] is not None
            assert rows[missing_id].status == FileStatus.SKIPPED_COMPLIANT.value
            assert rows[completed_id] is not None
            assert rows[completed_id].status == FileStatus.COMPLETED.value
            assert rows[completed_id].file_path == str(completed_source)


async def test_cancel_queue_and_active_jobs(tmp_path: Path):
    import asyncio

    app = create_app(
        config=_test_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        async with app.state.session_factory() as session:
            waiting_health = MediaFile(
                library_name="tv",
                file_path=str(tmp_path / "waiting_health.mkv"),
                file_size=100,
                mtime_ns=1,
                status=FileStatus.HEALTH_PENDING.value,
            )
            waiting_encode = MediaFile(
                library_name="tv",
                file_path=str(tmp_path / "waiting_encode.mkv"),
                file_size=100,
                mtime_ns=2,
                status=FileStatus.ENCODE_PENDING.value,
                probe_metadata_json="{}",
                matched_video_profile="v1",
            )
            active_encode = MediaFile(
                library_name="tv",
                file_path=str(tmp_path / "active_encode.mkv"),
                file_size=100,
                mtime_ns=3,
                status=FileStatus.ENCODING.value,
                probe_metadata_json="{}",
                matched_video_profile="v1",
            )
            completed = MediaFile(
                library_name="tv",
                file_path=str(tmp_path / "done.mkv"),
                file_size=100,
                mtime_ns=4,
                status=FileStatus.COMPLETED.value,
            )
            session.add_all([waiting_health, waiting_encode, active_encode, completed])
            await session.commit()
            wh_id = waiting_health.id
            we_id = waiting_encode.id
            ae_id = active_encode.id
            done_id = completed.id

        # Simulate a running encode task tracked by the scheduler.
        started = asyncio.Event()
        cancelled_flag = False

        async def _fake_encode() -> None:
            nonlocal cancelled_flag
            started.set()
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                cancelled_flag = True
                raise

        fake_task = asyncio.create_task(_fake_encode())
        app.state.scheduler._track_job(
            fake_task, app.state.scheduler._active_encode_tasks, ae_id
        )
        await started.wait()

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            # Waiting health check -> health_failed
            res = await client.post(f"/api/queues/{wh_id}/cancel")
            assert res.status_code == 200
            body = res.json()["item"]
            assert body["status"] == FileStatus.HEALTH_FAILED.value
            assert body["next_retry_at"] is None
            assert body["last_error"] == "Cancelled by user"
            assert body["cancelled"] is True
            assert body["health_retries"] == 0

            # Waiting encode -> encode_failed (via UI route redirect)
            ui = await client.post(
                f"/ui/queues/{we_id}/cancel?kind=encode&page=2",
                follow_redirects=False,
            )
            assert ui.status_code == 303
            assert ui.headers["location"] == "/queues/encode?page=2"

            # Active encode -> cancels task and marks encode_failed
            res = await client.post(f"/api/queues/{ae_id}/cancel")
            assert res.status_code == 200
            assert cancelled_flag is True
            body = res.json()["item"]
            assert body["status"] == FileStatus.ENCODE_FAILED.value
            assert body["next_retry_at"] is None
            assert body["last_error"] == "Cancelled by user"
            assert body["cancelled"] is True
            assert body["encode_retries"] == 0

            # Retrying cancelled encode keeps probe metadata -> encode_pending
            retry = await client.post(f"/api/failed/{ae_id}/retry")
            assert retry.status_code == 200
            assert retry.json()["item"]["status"] == FileStatus.ENCODE_PENDING.value
            assert retry.json()["item"]["cancelled"] is False

            # Non-cancellable status -> 409
            bad = await client.post(f"/api/queues/{done_id}/cancel")
            assert bad.status_code == 409

            # Dashboard cancel redirect target
            ui_dash = await client.post(
                f"/ui/queues/{wh_id}/cancel?kind=dashboard",
                follow_redirects=False,
            )
            assert ui_dash.status_code == 303
            assert ui_dash.headers["location"] == "/"

            # Queue pages render Cancel buttons
            hq = await client.get("/queues/health")
            assert hq.status_code == 200
            eq = await client.get("/queues/encode")
            assert eq.status_code == 200
            assert "Cancel" in eq.text

        async with app.state.session_factory() as session:
            we_row = await session.get(MediaFile, we_id)
            assert we_row is not None
            assert we_row.status == FileStatus.ENCODE_FAILED.value
            assert we_row.next_retry_at is None
            assert we_row.last_error == "Cancelled by user"
            assert we_row.cancelled is True
            assert we_row.encode_retries == 0
