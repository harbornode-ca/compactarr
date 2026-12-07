# Compactarr Implementation Plan

## Goal Description
Build **Compactarr**, a self-hosted automated video library compaction service that runs locally as a single-process Python web app. It scans configured media libraries, validates file health with `ffprobe`/`ffmpeg`, normalizes and transcodes video/audio/subtitle streams with FFmpeg (supporting CPU and NVIDIA/Intel/AMD hardware acceleration), updates MKV metadata with `mkvpropedit`, safely replaces original files, and exposes a real-time FastAPI + Jinja2 web dashboard for monitoring queues, managing failed items, and tracking disk space saved.

---

## Architecture Overview

```mermaid
flowchart LR
    Scanner["Folder Scanner<br/>(scan.time interval)"] -->|New / Changed Files| HQ["Health Check Queue<br/>(HandBrakeCLI + FFprobe)"]
    HQ -->|".mkv"| MKV1["mkvpropedit<br/>(track stats + tags)"]
    MKV1 --> Check{"Needs Encode?"}
    HQ -->|"Non-MKV"| Check
    HQ -->|Error| HFQ["Health Failed Queue<br/>(wait.healthcheck / retry.healthcheck)"]
    HFQ -->|Retry| HQ
    HFQ -->|Exhausted| PF["Permanently Failed"]

    Check -->|Already Compliant| Done["Skip / Mark Compliant"]
    Check -->|Yes| EQ["Encode Queue<br/>(FFmpeg CPU/GPU Workers)"]
    EQ -->|"Temp 16-hex dir"| Wrap["Wrapping Up<br/>(mkvpropedit + Safe Replace)"]
    Wrap --> Hist["Encode History<br/>(Space Saved Stats)"]
    EQ -->|Error| EFQ["Encode Failed Queue<br/>(wait.encode / retry.encode)"]
    EFQ -->|Retry| EQ
    EFQ -->|Exhausted| PF

    SQLite[("SQLite DB")] <--> Scanner & HQ & EQ & HFQ & EFQ & Hist
    FastAPI["FastAPI + Jinja2 + WebSocket"] <--> SQLite
```

---

## Components

### 1. Project & Dependency Setup (`uv`, Python)
- [pyproject.toml](pyproject.toml): Python `>=3.12`, `fastapi`, `jinja2`, `uvicorn[standard]`, `pydantic`, `aiosqlite`, `sqlalchemy[asyncio]`, plus `compactarr = "compactarr.main:cli"` script entrypoint.
- [config.toml](config.toml): Validated TOML configuration with `[general]`, `[hardware-accel]`, `[[library]]`, `[[video-profile]]`, `[[audio-profile]]`, and `[[subtitle-profile]]`.

### 2. Configuration & Startup Validation (`compactarr/config.py`)
- Pydantic v2 models with `"yes"`/`"no"` coercion and `profile.vid` supporting a single profile name, list of profile names, or `"auto"`.
- `startup_validate()` checks read/write access to `encode-dir` and every library `path`, and verifies `ffmpeg`, `ffprobe`, and `mkvpropedit` are executable.

### 3. Database Layer (`compactarr/db/`)
- Async SQLite (WAL mode) with `MediaFile`, `EncodeHistory`, and `JobLog` models in [models.py](compactarr/db/models.py) and [session.py](compactarr/db/session.py).

### 4. Core Media Pipeline (`compactarr/pipeline/`)
- **Scanner** ([scanner.py](compactarr/pipeline/scanner.py)): Periodic recursive scan tracking `(file_path, file_size, mtime_ns)`.
- **Health Check** ([health_check.py](compactarr/pipeline/health_check.py), [probe.py](compactarr/pipeline/probe.py)): `ffprobe` + `ffmpeg` readability check + `mkvpropedit --add-track-statistics-tags`, profile matching, compliance evaluation, and retry/permanently-failed transitions.
- **FFmpeg Builder & Encoder** ([ffmpeg_builder.py](compactarr/pipeline/ffmpeg_builder.py), [encoder.py](compactarr/pipeline/encoder.py)): CPU/NVENC/QSV/VAAPI, VBR/CBR, HDR/10-bit, 8ch→6ch / 6ch→2ch downmixing, 2-pass `loudnorm` with `max-lu` gain cap, 16-char hex temp directories, `-progress pipe:1` WebSocket streaming, and safe atomic file replacement.
- **Scheduler** ([scheduler.py](compactarr/pipeline/scheduler.py)): Startup job recovery, periodic scans, retry promotion, and bounded CPU/GPU worker pools.

### 5. FastAPI Backend & Jinja2 Web UI (`compactarr/api/`, `compactarr/templates/`)
- REST & WebSocket API in [routes.py](compactarr/api/routes.py) (`/api/health`, `/api/dashboard`, `/api/queues`, `/api/failed`, `/api/failed/{id}/logs`, `/api/failed/{id}/retry`, `/api/failed/{id}/ignore`, `/api/history`, `/api/scan`, `/api/ws`, plus `/docs`).
- Server-rendered Jinja2 HTML UI in [ui_routes.py](compactarr/api/ui_routes.py) and [base.html](compactarr/templates/base.html) (`Dashboard`, `Queues`, `Failed`, `History`) with zero separate frontend server or Node.js dependency.

### 6. Roadmap
See [roadmap.md](roadmap.md) for the canonical breakdown of implemented **v0.1**, **v0.2**, and **v0.3** milestones and planned **v0.5** work.

---

## Verification Status (Complete)
1. **Automated Tests**: `cd backend && uv run ruff check compactarr tests && uv run pytest -v` — **0 lint errors, 8/8 tests passed**.
2. **Local Live Run**: Debian packages (`ffmpeg`, `mkvtoolnix`) installed, `config.toml` configured, and `uv run --project backend compactarr` verified running locally with active encoding in `http://127.0.0.1:8000`.
