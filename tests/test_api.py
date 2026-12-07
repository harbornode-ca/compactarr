"""Integration tests for FastAPI REST & WebSocket endpoints."""

from httpx import ASGITransport, AsyncClient

from compactarr.config import AppConfig
from compactarr.db.models import EncodeHistory, FileStatus, JobLog, MediaFile
from compactarr.main import create_app


def _test_config() -> AppConfig:
    return AppConfig.model_validate(
        {
            "library": [
                {
                    "name": "tv",
                    "path": "/tmp",
                    "profile": {"vid": "v1", "snd": "s1", "sub": "sub1"},
                }
            ],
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
