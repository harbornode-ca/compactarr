# Compactarr Roadmap

## v0.1 (Implemented)
- **TOML Configuration & Startup Validation**: Pydantic v2 validation for `config.toml`, library/encode-dir read/write checks, and executable verification for `ffmpeg`, `ffprobe`, and `mkvpropedit`.
- **SQLite Persistence**: Async SQLite (WAL mode) tracking `MediaFile`, `EncodeHistory`, and `JobLog`.
- **Recursive Folder Scanner**: Periodic library scans tracking `(file_path, file_size, mtime_ns)` to detect new or modified files without re-queuing unchanged/completed ones.
- **Health Check Pipeline**: Stream inspection and readability checks with `ffprobe` + `ffmpeg`, `mkvpropedit --add-track-statistics-tags` (plus track language/title metadata) for `.mkv` files, video profile matching, and retry/permanently-failed queues.
- **FFmpeg Encoder & Wrapping Up**:
  - CPU (`libx264`, `libx265`, `libsvtav1`), NVIDIA NVENC, Intel QSV, and AMD VAAPI support.
  - VBR/CBR rate control, 10-bit & HDR preservation, 8ch→6ch and 6ch→2ch audio downmixing, 2-pass `loudnorm` with `max-lu` gain cap, and language-based audio/subtitle filtering.
  - Unique 16-character hexadecimal temp directories, live `-progress pipe:1` WebSocket streaming, and safe atomic file replacement.
- **FastAPI + Jinja2 Web UI & API**: Built-in server-rendered Dashboard, Queues, Failed (with log viewer, Retry, and Ignore), History, `/api/*` endpoints, `/api/ws` WebSocket, and `/docs` Swagger UI.

---

## v0.2 (Implemented)

### Configuration & System Services
1. **Server Host/Port in `config.toml`**: Allow configuring the web server bind host and port in `config.toml` (supporting non-localhost addresses such as `0.0.0.0` or a LAN IP).
2. **Audio Downmix Default**: Align `config.toml` comments and audio profile defaults so `downmix-6-channel` defaults to `"no"` unless explicitly enabled in the profile.
3. **`systemd` Service Template**: Add a `systemd` unit file template for running Compactarr in the background.
4. **`dinit` Service Template**: Add a `dinit` service template for running Compactarr in the background.

### Pipeline, Health Check & Compliance
5. **Fix Health Check Dispatch & Queueing**: Fix health check execution so discovered files reliably run health checks and transition to the encode queue.
6. **File Read/Write Access Check**: Verify read and write access on each file during the health check stage.
7. **Extended FFmpeg/FFprobe Metadata**: Scan and record video codec, video bitrate, number of audio streams, codec for kept audio language(s), primary audio bitrate, subtitle format, and whether subtitles are available for the specified language(s).
8. **MKV Property Updates**: Update `.mkv` file properties via `mkvpropedit` using the scanned stream and file details.
9. **Compliance Check Refinement**: Skip encoding only when a file already matches the target video codec and has a bitrate `<= target-kbps`.
10. **Record Skipped Files in History**: Record `skipped_compliant` files in `encode_history` so all processed files appear in history.

### Web UI & Dashboard
11. **Dashboard Top-Row 4-Card Layout**: Remove the Space Saved card and display 4 slightly smaller cards across the top:
    - Box 1: Health Check Workers (CPU & GPU)
    - Box 2: Queued for Health Check
    - Box 3: Encoder Workers (CPU & GPU)
    - Box 4: Queued for Encoder
12. **Dashboard Active & Next-10 Encode Section**: Display active encodes alongside a compact table of the next 10 queued encode items.
13. **Dashboard Active & Next-10 Health Check Section**: Add an active Health Check section alongside a compact table of the next 10 queued health check items.
14. **Item Card Size & Savings Projection**: Display original size, projected output size, and projected savings percentage on item cards.
15. **Queues Tab Split & Pagination**: Split the Queues tab into two 10-item paginated tables (Encode Queue with File, Library, Profile, Video, Audio, Subtitles icon, Current Size, Projected Size, Est. Savings; and Health Check Queue with File, Library, Size).
16. **Failed Tab Pagination**: Add 10-item pagination and separate Health Check / Encode failure views on the Failed tab.
17. **History Tab Pagination**: Add pagination on the History tab (including skipped files).
18. **`skip-savings-pct` & 90% HEVC Cap**: Add `[general]` `skip-savings-pct` to skip target-codec files below a minimum savings %, and encode non-HEVC below-threshold files in HEVC at 90% of current video bitrate.
19. **Startup Orphaned Temp Cleanup**: Clean up leftover files/folders in `encode-dir` and `*.compactarr_tmp` files in library directories on startup.
20. **Library `import-path` & `export-path`**: Support separate `import-path` and `export-path` directories per `[[library]]`.

---

## v0.3 (Implemented)
1. **Docker & Docker Compose**: Dockerfile and `docker-compose.yml` for running Compactarr in a container, with the image published to `ghcr.io/harbornode-ca/compactarr` (linux/amd64) on each `v*` tag. NVIDIA (NVIDIA Container Toolkit) and VAAPI (Intel/AMD) GPU passthrough is documented in the README.

---

## v0.5 (Planned)
1. **Authentication**: Add a login form and session management to secure the web UI and API.
2. **Simultaneous Multi-Vendor GPU Support**: Allow using more than one GPU vendor at the same time (e.g., NVIDIA NVENC alongside onboard AMD/Intel VAAPI/QSV) without requiring multi-card selection within the same vendor.
