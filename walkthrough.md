# Compactarr Implementation Walkthrough

## v0.2 Changes Made

### Configuration & System Services
- Added `host`, `port`, and `skip-savings-pct` settings under `[general]` in [config.py](compactarr/config.py) and [config.toml](config.toml), wired into `cli()` in [main.py](compactarr/main.py), plus optional `import-path` / `export-path` per `[[library]]`.
- Aligned `downmix-6-channel` comment in [config.toml](config.toml) with the `"no"` default.
- Removed `HandBrakeCLI` / `handbrake-cli` as a requirement from `startup_validate()`, `config.toml`, and all project documentation.
- Added background service templates with configurable user/group in [compactarr.service](deploy/systemd/compactarr.service) (`systemd`) and [compactarr](deploy/dinit/compactarr) (`dinit`).

### Database, Health Check & Pipeline
- Added `projected_size_bytes` on `MediaFile` and `outcome` (`"encoded"` | `"skipped"`) on `EncodeHistory` in [models.py](compactarr/db/models.py) with automatic `ALTER TABLE` migrations in [session.py](compactarr/db/session.py).
- Updated [health_check.py](compactarr/pipeline/health_check.py) to verify file read/write access (`os.R_OK | os.W_OK`), run `mkvpropedit --add-track-statistics-tags` before `ffprobe` on `.mkv` files, inspect streams via `ffprobe`, run a lightweight `ffmpeg` decode readability check, and record `skipped_compliant` items in `encode_history` (`outcome="skipped"`).
- Updated [probe.py](compactarr/pipeline/probe.py) to parse MKV `BPS` tags, populate extended metadata (`audio_stream_count`, `primary_audio_bitrate_kbps`, `kept_audio_codecs`, `subtitle_formats`, `has_target_subtitles`), strictly enforce `<= target-kbps` in `is_file_compliant()`, and compute `estimate_projected_size_bytes()`.
- Updated [scheduler.py](compactarr/pipeline/scheduler.py) and [events.py](compactarr/pipeline/events.py) to track `active_cpu_health` and `active_gpu_health` separately and publish `health_started` / `health_finished` events.
- Updated [encoder.py](compactarr/pipeline/encoder.py) to include `original_size_bytes`, `projected_size_bytes`, and `projected_savings_pct` in live progress events.

### Web UI & Dashboard
- Redesigned [dashboard.html](compactarr/templates/dashboard.html), [routes.py](compactarr/api/routes.py), and [ui_routes.py](compactarr/api/ui_routes.py) with the 4 compact top cards (*Health Check Workers CPU/GPU*, *Queued for Health Check*, *Encoder Workers CPU/GPU*, *Queued for Encoder*), Active + Next 10 tables for both Encode and Health Check, and original/projected size + savings % on item cards.
- Split and paginated [queues.html](compactarr/templates/queues.html) and [failed.html](compactarr/templates/failed.html) into separate Encode and Health Check tables, and paginated [history.html](compactarr/templates/history.html) with `Encoded` / `Skipped` outcome badges.

---

## Verification Results

- **Backend Linting**: `uv run ruff check compactarr tests` — **0 errors**
- **Backend Tests**: `uv run pytest -v` — **11 passed in 0.33s** across [test_config.py](tests/test_config.py), [test_scanner.py](tests/test_scanner.py), [test_ffmpeg_builder.py](tests/test_ffmpeg_builder.py), and [test_api.py](tests/test_api.py).
