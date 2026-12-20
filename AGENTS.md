# AGENTS.md — Compactarr Developer & Agent Guide

## Project Overview
- **Name**: Compactarr (current version: `0.5.2`)
- **Goal**: Automated, self-hosted video library compaction service that scans media libraries, validates file health, normalizes audio, transcodes video into smaller streamable files, safely replaces originals, and provides a built-in web UI for monitoring.
- **Documentation Location**: All project documentation (`README.md`, including its Implemented and Roadmap sections) lives in the repository root. Keep the docs consistent when making changes.

## Architecture & Decisions
- **Backend**: Python `>=3.12`, `uv`, FastAPI, Pydantic v2, SQLAlchemy 2.0 (async) + `aiosqlite`.
- **Frontend**: Server-rendered HTML via FastAPI `Jinja2Templates` (`compactarr/templates/`) with inline CSS and WebSocket (`/api/ws`) live progress. **Decision**: Do NOT use Node.js, TypeScript, or a separate frontend HTTP server.
- **Database**: SQLite with WAL mode enabled (`data/compactarr.db`).
- **Distribution**: Local Python app run via `uv run compactarr` from the repository root, and a Docker image published to `ghcr.io/harbornode-ca/compactarr` (linux/amd64) by the `docker-publish` GitHub Actions workflow on `v*` tags. The image relies on host GPU passthrough (NVIDIA Container Toolkit or `/dev/dri` for VAAPI). All runtime settings live in SQLite and are managed through the web Settings page; no configuration file is required, and `compose.yml` is the Docker template.
- **System Dependencies (Debian)**: `ffmpeg` (includes `ffprobe`), `mkvtoolnix` (`mkvpropedit`).

## Development History

- **v0.6.1 (queue page polish)**: The Encode queue shows per-library projected savings cards matching the History page's savings cards, and the redundant Encode/Health cross-links were removed now that both queues are in the top navigation.
- **v0.6.0 (UI refresh and encode efficiency)**: OVERWORLD-inspired server-rendered UI with switchable light "parchment" and dark "pixel night" themes, a locally bundled Jersey 25 display font (OFL) served from `/static`, and chunky hard-shadow components. The Encode and Health Check queues are now separate pages (`/queues/encode`, `/queues/health`), both in the top navigation, with projected savings shown per encode item. Low-savings audio codec/bitrate differences no longer trigger an encode when projected savings is below Skip Savings Threshold and every audio codec is a supported profile option (unwanted languages and missing downmixes still encode). FFmpeg reads library sources in place by default with an optional Copy Before Encode toggle; a source that changed during encoding is marked Failed with stale probe data cleared so Retry reprocesses it through the health check. GPU health workers were removed (health checks are CPU-only).
- **v0.5.2 (database-only configuration)**: Removed `config.example.toml`, the local `config.toml`, the legacy TOML import path, and `COMPACTARR_CONFIG`. Fresh settings always come from built-in defaults and are managed through the web UI. Renamed the Docker template to `compose.yml` and removed config-file mounts.
- **v0.5.1 (container startup and networking)**: Fresh Docker settings default encode-dir to writable `/data/encode` via `COMPACTARR_ENCODE_DIR`; invalid encode paths are non-fatal startup warnings. Host/port are environment-only (`COMPACTARR_HOST`, `COMPACTARR_PORT`, defaults `127.0.0.1:8383`), schema 3 removes saved bind fields, and `compose.yaml` publishes on host loopback by default with documented bind-address choices.
- **v0.5.0 (settings redesign)**: Settings dialogs save profile and root-folder changes immediately through targeted APIs. General/hardware retry waits now use minutes (legacy hours migrate ×60), fresh hosts default to 127.0.0.1:8383 while upgraded databases retain port 8000, and saved bind values apply after restart unless environment overrides remain. Sonarr/Radarr are singleton optional connections with explicit per-root local/profile mappings and no defaults. Profiles are ordered video/audio/subtitle with add/remove dialogs; audio supports 8/6/2-channel keep/downmix plans and normalization gating. Hardware separates CPU-only health concurrency from CPU/GPU encode switches. Settings schema is version 2; the first legacy instance is retained and extras dropped with a warning.
- **v0.4.0 (API libraries & settings UI)**: Runtime `config.toml` replaced by a SQLite-backed Settings page (`/settings`) with env bootstrap (`COMPACTARR_DB`, `COMPACTARR_HOST`, `COMPACTARR_PORT`) and one-time legacy import. Libraries are discovered from Sonarr/Radarr root folders with path mappings and per-root profile overrides; manual `[[library]]`, `import-path`, and `export-path` are removed. Scanner tracks directories, detects size changes, and uses SHA-256 hashes to recognize same-size new/processed files. Encodes copy the source into `encode-dir`, stage verified output beside the original with a `.compactarr_tmp` suffix, delete the old file, rename into place, and queue retried Sonarr/Radarr rescan commands.
- **v0.1**: Initial local implementation completed and verified on Debian against a local movies library and encode directory.
- **v0.2**: Completed — health check R/W & `ffmpeg`/`ffprobe`/`mkvpropedit` pipeline fixes (removed HandBrake), extended FFprobe metadata, compliance (`skip-savings-pct`, 90% HEVC cap for non-HEVC below-threshold) & skipped-history tracking, startup orphaned temp file cleanup, library `import-path`/`export-path`, Dashboard 4-card layout + next-10 tables, 10-item paginated Queues/Failed & 25-item paginated History, projected size/savings on cards, `downmix-6-channel` default `"no"`, `config.toml` host/port, and `systemd`/`dinit` templates.
- **v0.3**: Docker packaging: `Dockerfile`, `docker-compose.yml`, GHCR publishing workflow, and README docs for NVIDIA Container Toolkit and VAAPI passthrough.
- **v0.3.1**: Copy-aware queuing. New and changed files are held in `file_pending` ("Pending" in the UI) until size and mtime are stable for `stability.window-seconds` (default 5), then queued for health check. Files still changing after `stability.timeout-minutes` (default 30) move to Health Check Failed. Existing queued files are re-checked on upgrade.
- **v0.3.3**: CVE remediation. Base image pinned to `python:3.14-slim-trixie` with `apt-get upgrade` (patches `openssl`/`libssl3t64`, `libzstd1`, `login.defs`), and `pip`/`setuptools` removed from the runtime image (not project dependencies). Resolves CVE-2026-107494, CVE-2026-124709, CVE-2026-107496, CVE-2026-121482, CVE-2026-35190, CVE-2026-84786, CVE-2026-95691, CVE-2026-95692, CVE-2026-107493, CVE-2026-120666, CVE-2026-124851, CVE-2026-135901, CVE-2025-47273, CVE-2026-59890, CVE-2026-97687, CVE-2026-97689, CVE-2026-97688, CVE-2026-114613, GHSA-6v7p-g79w-8964. CVE-2023-49092 (`rsa`) is a scanner artifact; `rsa` is not installed.
- **v0.3.4**: Queue bump control. Added a "Bump" action for waiting items on both Health Check and Encode queues to move them to the top of dispatch/display order (most-recently-bumped first, then FIFO), with API/UI endpoints and lightweight `bumped_at` DB migration.
- **v0.3.5**: Strict skip rules & reprocess. Files are skipped only when they are MKV, passed `mkvpropedit`, and meet video bitrate, audio bitrate, and audio-language cutoffs; skipped files move from `import-path` to `export-path` (replacing existing destination files), `mkvpropedit` failures become Health Check Failed, and History gained a Reprocess action (API/UI) that moves a processed file back to `import-path` and restarts the health check. Shared safe-replace/path-mapping helpers moved to `compactarr/pipeline/files.py`.
- **v0.3.6**: History top-of-page **Reprocess Skipped** bulk action (API/UI) requeues every `skipped_compliant` file through health check and back to ingress; video encoding now caps effective target bitrate at the source bitrate when below the profile target so files are never encoded at a higher video bitrate.
- **v0.3.7**: Docker data-volume permission fix and DB preflight. Added `docker-entrypoint.sh` that starts as root, chowns the `COMPACTARR_DB` directory and existing SQLite files to `PUID:PGID`, then drops privileges with `gosu`; updated Dockerfile/compose to pass `PUID`/`PGID` as environment variables instead of a compose `user:` override. Added `validate_db_path()` startup validation with clear path/UID/GID/owner diagnostics and README Docker troubleshooting.
- **v0.4 (planned)**: Web UI & API authentication form and an arm64 Docker image.
- **v0.5 (planned)**: Simultaneous multi-vendor GPU support (e.g., NVIDIA + AMD/Intel VAAPI).

## Key Rules & Conventions
1. **Configuration (SQLite Settings page):**
   - Library and profile names must be unique and alphanumeric only (`A-Z`, `a-z`, `0-9`).
   - Boolean-like strings `"yes"`/`"no"` are coerced via `YesNoBool` in `compactarr/config.py`.
   - `downmix-6-channel` must default to `False` (`"no"`) unless explicitly enabled in `[[audio-profile]]`.
   - Configured root video selections support a list of profile names or `"all"`; retired legacy defaults use `"auto"`.
2. **File & Temp Handling**:
   - Encodes must write to a uniquely generated 16-character hexadecimal folder inside `encode-dir` (with collision check).
   - Replacement in the library must copy to `<target>.compactarr_tmp`, verify non-empty output, delete the original, and atomically rename into place.
   - Do not rely on filename alone when scanning; track `(file_path, file_size, mtime_ns)`.
3. **Code Quality & Verification**:
   - Run linter and tests from the repository root after any code change:
     ```bash
     uv run ruff check compactarr tests
     uv run pytest -v
     ```
   - Never fabricate test results or claim commands passed unless observed after the final edit.
