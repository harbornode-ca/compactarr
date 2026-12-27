"""Tests for log capture, formats, rotation/retention, Logs page/API, live WS, disk warning."""

import asyncio
import gzip
import json
import logging
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from compactarr.api.routes import websocket_logs
from compactarr.config import AppConfig
from compactarr.db.models import DashboardNotice
from compactarr.logs import LogService, format_log_record, log_category_for
from compactarr.main import create_app


def _config() -> AppConfig:
    return AppConfig.model_validate(
        {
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


def _segment_text(service: LogService, category: str) -> str:
    files = [f for f in service.list_files(category) if not f["compressed"]]
    if not files:
        return ""
    path = service.category_dir(category) / files[0]["name"]
    return path.read_text(encoding="utf-8")


def test_log_formatters():
    ts = datetime(2026, 12, 26, 20, 2, 10, tzinfo=UTC)
    kwargs = {
        "timestamp": ts,
        "level": "WARNING",
        "logger_name": "compactarr.pipeline.encoder",
        "message": "line one\nline two",
        "pid": 4242,
    }

    parsed = json.loads(format_log_record("json", **kwargs))
    assert parsed == {
        "timestamp": "2026-12-26T20:02:10Z",
        "level": "WARNING",
        "logger": "compactarr.pipeline.encoder",
        "message": "line one\nline two",
    }
    with_exc = json.loads(
        format_log_record("json", exc_text="Traceback: boom\n  at x", **kwargs)
    )
    assert with_exc["exception"] == "Traceback: boom\n  at x"

    syslog = format_log_record("syslog", **kwargs)
    assert "\n" not in syslog
    assert "compactarr[4242] WARNING compactarr.pipeline.encoder: line one\\nline two" in syslog

    clf = format_log_record("clf", **kwargs)
    assert clf.startswith('- - - [26/Dec/2026:20:02:10 +0000] "WARNING ')
    assert "\n" not in clf

    with pytest.raises(ValueError):
        format_log_record("elf", **kwargs)


def test_log_category_routing():
    assert log_category_for("compactarr.pipeline.scheduler") == ["main"]
    assert log_category_for("compactarr.pipeline.encoder") == ["encode"]
    assert log_category_for("compactarr.pipeline.health_check") == ["health"]
    assert log_category_for("compactarr.arr", arr_kind="sonarr") == ["sonarr"]
    assert log_category_for("compactarr.arr", arr_kind="radarr", levelno=logging.ERROR) == [
        "radarr",
        "failed",
    ]
    assert log_category_for("compactarr.pipeline.encoder", levelno=logging.ERROR) == [
        "encode",
        "failed",
    ]
    assert log_category_for("compactarr.arr", arr_kind="arr") == ["main"]


def test_log_settings_defaults_and_validation():
    config = _config()
    logs = config.general.logs
    assert logs.apply_all is False
    assert logs.main.format == "json"
    assert logs.main.daily_time == "00:00"
    assert logs.main.keep == 7
    assert logs.main.compressed_keep == 7
    assert logs.effective("encode") is logs.encode

    logs.encode.format = "syslog"
    assert logs.effective("encode").format == "syslog"
    logs.apply_all = True
    logs.shared.format = "clf"
    assert logs.effective("encode").format == "clf"
    assert logs.effective("sonarr").format == "clf"

    with pytest.raises(ValidationError):
        AppConfig.model_validate({"general": {"logs": {"main": {"daily-time": "25:00"}}}})
    with pytest.raises(ValidationError):
        AppConfig.model_validate({"general": {"logs": {"main": {"format": "yaml"}}}})
    with pytest.raises(ValidationError):
        AppConfig.model_validate({"general": {"logs": {"main": {"format": "elf"}}}})


async def test_log_service_routes_records_and_generates_deltas(tmp_path: Path):
    config = _config()
    service = LogService(tmp_path / "logs", config)
    await service.start()
    try:
        logging.getLogger("compactarr.pipeline.scheduler").info("scan complete")
        logging.getLogger("compactarr.pipeline.encoder").warning("encode warn")
        logging.getLogger("compactarr.arr").warning(
            "radarr notice", extra={"arr_kind": "radarr"}
        )
        logging.getLogger("compactarr.pipeline.health_check").error("health boom")

        assert "scan complete" in _segment_text(service, "main")
        assert "encode warn" in _segment_text(service, "encode")
        assert "encode warn" not in _segment_text(service, "main")
        assert "radarr notice" in _segment_text(service, "radarr")
        assert "health boom" in _segment_text(service, "health")
        assert "health boom" in _segment_text(service, "failed")

        first = await service.generate("main")
        assert "scan complete" in first.read_text(encoding="utf-8")

        logging.getLogger("compactarr.pipeline.scheduler").info("second scan")
        second = await service.generate("main")
        second_text = second.read_text(encoding="utf-8")
        assert "second scan" in second_text
        assert "scan complete" not in second_text
    finally:
        await service.stop()


async def test_log_retention_compresses_and_prunes(tmp_path: Path):
    config = _config()
    config.general.logs.main.keep = 2
    config.general.logs.main.compressed_keep = 2
    service = LogService(tmp_path / "logs", config)
    directory = service.category_dir("main")
    directory.mkdir(parents=True)
    for day in range(1, 7):
        (directory / f"main-2026010{day}-000000.json").write_text(
            f"day {day}\n", encoding="utf-8"
        )

    await service.apply_retention("main")

    files = service.list_files("main")
    names = [entry["name"] for entry in files]
    plain = [entry for entry in files if not entry["compressed"]]
    compressed = [entry for entry in files if entry["compressed"]]
    assert [entry["name"] for entry in plain] == [
        "main-20260106-000000.json",
        "main-20260105-000000.json",
    ]
    assert [entry["name"] for entry in compressed] == [
        "main-20260104-000000.json.gz",
        "main-20260103-000000.json.gz",
    ]
    assert "main-20260101-000000.json" not in names
    day_four = gzip.decompress((directory / names[2]).read_bytes()).decode()
    assert day_four == "day 4\n"
    assert service.resolve_download("main", "../secret.txt") is None
    assert service.resolve_download("main", "main-20260106-000000.json") is not None


async def test_logs_api_pages_and_settings(tmp_path: Path):
    app = create_app(
        config=_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        service = LogService(tmp_path / "logs", app.state.config)
        app.state.log_service = service
        directory = service.category_dir("main")
        directory.mkdir(parents=True)
        (directory / "main-20260101-000000.json").write_text(
            '{"level":"INFO"}\n', encoding="utf-8"
        )

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            page = await client.get("/logs")
            assert page.status_code == 200
            assert 'href="/logs"' in page.text
            assert "Main Logs" in page.text
            assert "Failed Logs" in page.text
            assert "main-20260101-000000.json" in page.text
            assert ">Live</button>" in page.text
            assert ">Generate</button>" in page.text
            assert ">Download</a>" in page.text
            assert "live-modal" in page.text

            download = await client.get("/ui/logs/main/files/main-20260101-000000.json")
            assert download.status_code == 200
            assert download.text == '{"level":"INFO"}\n'

            traversal = await client.get("/ui/logs/main/files/%2e%2e%2fsecret.txt")
            assert traversal.status_code == 404

            generated = await client.post("/ui/logs/main/generate")
            assert generated.status_code == 200
            assert "main-" in generated.headers["content-disposition"]

            listing = await client.get("/api/logs")
            assert listing.status_code == 200
            categories = listing.json()["categories"]
            assert categories["main"]["label"] == "Main"
            assert categories["main"]["settings"]["format"] == "json"
            assert any(
                f["name"] == "main-20260101-000000.json"
                for f in categories["main"]["files"]
            )

            bad_generate = await client.post("/api/logs/nope/generate")
            assert bad_generate.status_code == 404

            settings_page = await client.get("/settings")
            assert "Apply same settings to all log types" in settings_page.text
            assert 'id="lg-apply-all"' in settings_page.text
            assert 'id="lg-main-format"' in settings_page.text
            assert 'id="lg-shared-set"' in settings_page.text

            settings = (await client.get("/api/settings")).json()["settings"]
            general = settings["general"]
            general["logs"]["apply-all"] = True
            general["logs"]["shared"]["format"] = "syslog"
            general["logs"]["shared"]["keep"] = 3
            put = await client.put("/api/settings/general", json=general)
            assert put.status_code == 200, put.text
            saved_logs = put.json()["settings"]["general"]["logs"]
            assert saved_logs["apply-all"] is True
            assert saved_logs["shared"]["format"] == "syslog"
            assert app.state.log_service.config.general.logs.shared.format == "syslog"
            assert app.state.log_service.effective("encode").keep == 3


class _FakeLogWebSocket:
    def __init__(self, service: LogService) -> None:
        self.app = SimpleNamespace(state=SimpleNamespace(log_service=service))
        self.sent: list[dict] = []
        self.disconnect_released = asyncio.Event()

    async def accept(self) -> None:
        pass

    async def send_json(self, message: dict) -> None:
        self.sent.append(message)

    async def receive(self) -> dict:
        await self.disconnect_released.wait()
        return {"type": "websocket.disconnect", "code": 1012}


async def test_logs_websocket_streams_records(tmp_path: Path):
    config = _config()
    service = LogService(tmp_path / "logs", config)
    await service.start()
    websocket = _FakeLogWebSocket(service)
    task = asyncio.create_task(websocket_logs(websocket, category="main"))  # type: ignore[arg-type]
    try:
        async def _wait_sent() -> None:
            while not websocket.sent:
                await asyncio.sleep(0.01)

        await asyncio.wait_for(_wait_sent(), timeout=2.0)
        assert websocket.sent[0]["type"] == "snapshot"

        logging.getLogger("compactarr.pipeline.scheduler").warning("live hello %s", "stream")

        async def _wait_line() -> None:
            while not any(m["type"] == "log_line" for m in websocket.sent):
                await asyncio.sleep(0.01)

        await asyncio.wait_for(_wait_line(), timeout=2.0)
        line = next(
            m["payload"]["line"] for m in websocket.sent if m["type"] == "log_line"
        )
        assert "live hello stream" in line
    finally:
        websocket.disconnect_released.set()
        await asyncio.wait_for(task, timeout=2.0)
        await service.stop()


async def test_dashboard_disk_warning_and_dismiss(monkeypatch):
    app = create_app(
        config=_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    warning = {
        "free_bytes": 1,
        "total_bytes": 100,
        "free_pct": 1.0,
        "free_human": "1 B",
        "total_human": "100 B",
    }
    monkeypatch.setattr(
        "compactarr.api.ui_routes.disk_space_warning", lambda path: dict(warning)
    )
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            page = await client.get("/")
            assert page.status_code == 200
            assert "Space is limited" in page.text
            assert "1.0% of 100 B" in page.text
            assert "Dismiss for 24 hours" in page.text

            dismissed = await client.post(
                "/ui/dashboard/disk-warning/dismiss", follow_redirects=False
            )
            assert dismissed.status_code == 303

            page = await client.get("/")
            assert "Space is limited" not in page.text

            async with app.state.session_factory() as session:
                notice = await session.get(DashboardNotice, 1)
                assert notice is not None
                assert notice.disk_dismissed_until is not None
                notice.disk_dismissed_until = datetime.now(UTC) - timedelta(hours=1)
                await session.commit()

            page = await client.get("/")
            assert "Space is limited" in page.text


def test_disk_space_warning_threshold(tmp_path: Path):
    from compactarr.logs import disk_space_warning

    usage = disk_space_warning(tmp_path)
    if usage is not None:  # only when this filesystem is actually below 10% free
        assert usage["free_pct"] < 10.0
        assert re.fullmatch(r"[\d.]+ [KMGT]B", usage["free_human"])
