# Compactarr

Compactarr is an automated video library compaction service that discovers libraries from Sonarr and Radarr root folders, validates file health, normalizes audio, transcodes video to smaller streamable formats using CPU or GPU hardware acceleration, safely replaces originals, notifies Sonarr/Radarr to rescan changes, and provides a built-in web dashboard and settings page.

## Features

- **API-Managed Libraries**: Configure one Sonarr and one Radarr connection on the **Settings** page. Compactarr reads each connection's `/api/v3/rootfolder` list and creates libraries only for roots with an explicit local directory and video/audio/subtitle profile selection. Root mappings are saved per folder and have no profile defaults. Manual `[[library]]` path configuration is not used.
- **Settings Page**: All runtime settings live in SQLite and are edited at `/settings`: encode directory and binary paths (with a server-side path browser), scan/retry/stability timing, CPU-only health concurrency, CPU/GPU encoding concurrency, profile cards, and single Sonarr/Radarr connections. Profile and root-folder dialogs save immediately; each saves only its own change and applies live where safe. API keys are stored in the database and redacted from UI/API responses.
- **Directory-First Scanning & Hash Recognition**: Scans each library for new directories, detects changed file sizes, and tracks `(file_path, file_size, mtime_ns)` in SQLite. Processed files store a SHA-256 hash; new files with the same size as a processed file in the same directory are hashed and recognized as the same file or a duplicate instead of being re-encoded. Mtime-only changes at the same size are also hash-checked before requeuing.
- **Copy-Aware Queuing**: New or changed files show as **Pending** until their size and mtime stop changing for a configurable window (default 5 seconds), then move to **Queued** for health checks and **Processing** while the check runs. A file that keeps changing for longer than the timeout (default 30 minutes) moves to the Health Check Failed list.
- **Health Check Pipeline**: Verifies file read/write access, updates `.mkv` track statistics/metadata via `mkvpropedit`, inspects streams with `ffprobe`, and runs a lightweight `ffmpeg` decode check. A file is skipped only when it is an MKV that passed `mkvpropedit` and meets the video bitrate, audio bitrate, and audio-language cutoffs. Skipped files stay in place.
- **Encode, Stage, Replace**: FFmpeg reads the library source directly by default, avoiding a full source copy that needlessly wears disks; the optional **Copy Before Encode** setting copies it into a unique 16-character hexadecimal folder inside `encode-dir` first for network-backed or fragile storage. The source is re-checked after encoding, and if it changed the item is marked failed with stale probe data cleared, so Retry runs the health check again instead of encoding outdated metadata. After encoding and verification, the output is copied back beside the original with a `.compactarr_tmp` suffix, verified, and only then is the old file deleted and the staged output renamed to the Sonarr/Radarr filename stem with the profile's container extension. Startup cleanup recovers a lone staged copy if the process crashed between delete and rename.
- **Sonarr/Radarr Update Notification**: After a successful replacement, Compactarr asks the owning Sonarr/Radarr instance to rescan the affected series or movie via the v3 command API. Failed notifications are retried with backoff without re-encoding the file; after three failures Compactarr requests one full series/movie refresh and stops.
- **Flexible Encoding**: Supports CPU (`libx264`, `libx265`, `libsvtav1`), NVIDIA NVENC, Intel QSV, and AMD VAAPI; VBR/CBR rate control; 10-bit and HDR preservation; 8ch→6ch / 6ch→2ch audio downmixing; 2-pass `loudnorm` with configurable max-gain cap; language-based audio/subtitle filtering; and never increases video bitrate when the source is already below the profile target.
- **Built-in Web UI & API**: FastAPI + Jinja2 dashboard with live WebSocket encode progress, health-check stage status and live elapsed running times, active job cards at the top of the **Encodes** and **Health Checks** pages, queue inspection, per-item Cancel actions for queued or running health checks and encodes, failed-item Retry and Redownload actions (which blocklists the previous release before searching again; the **Delete on redownload** setting controls whether the failed file is deleted first or kept to be overwritten by its replacement), encode history with in-place Reprocess actions, settings management, and Swagger docs at `/docs`.
- **Pause Controls**: The Dashboard **Pause** button opens a popup asking **Pause Now** or **Pause After Current Encode**. Pause Now immediately cancels running health checks and encodes, returns them to their pending queues (an interrupted encode restarts from the beginning on resume), and halts scanning, file-stability promotion, retry promotion, Sonarr/Radarr refreshes, and all dispatch until resumed. Pause After Current Encode instead lets running jobs finish without starting anything new, then pauses everything the same way. While paused the button turns red and reads **Paused**; clicking it resumes (while draining it reads **Pausing…** and the popup offers Pause Now or Resume). The state updates live over WebSocket, is also available via `POST /api/pause`, `POST /api/pause-after-current`, and `POST /api/resume`, and is in-memory only (a restart clears it).
- **Logs Page & Log Files**: A top-navigation **Logs** page lists generated log files for Main, Encode, Health Check, Sonarr, Radarr, and Failed categories, each with a **Live** button (modal window streaming the current log over WebSocket as it is generated) and a **Generate** button that closes the current segment — everything logged since the last completed generation — and downloads it, plus **Download** buttons for retained files. Per-category format, daily generation time, plain-log retention, and compressed-archive retention are configured in the Settings page **Logs** section (with an "apply same settings to all" switch). See [Log formats](#log-formats). If free space on the data volume drops below 10%, the Dashboard shows a dismissible (24-hour) space warning.

## Prerequisites (Debian / Ubuntu)

Install the required media tools and `uv`:

```bash
sudo apt update && sudo apt install -y ffmpeg mkvtoolnix
```

*(Optional for Intel/AMD VAAPI hardware acceleration: `sudo apt install -y vainfo intel-media-va-driver mesa-va-drivers`.)*

## Configuration

Runtime configuration is stored in the SQLite database and edited in the web UI at **Settings**. No configuration file is required or read. Bind host/port are environment-only and default to `127.0.0.1:8383`.

Bootstrap environment variables are available before the settings database is opened:

| Variable | Default | Purpose |
|---|---|---|
| `COMPACTARR_DB` | `data/compactarr.db` | SQLite database path (settings, queues, history, hashes) |
| `COMPACTARR_HOST` | `127.0.0.1` | Web server bind host |
| `COMPACTARR_PORT` | `8383` | Web server bind port |
| `COMPACTARR_ENCODE_DIR` | `/mnt/encode` (`/data/encode` in Docker) | Encode directory used only when creating a fresh settings document |

Bind host/port settings are not stored in the database. If an encode directory cannot be created or written, Compactarr still starts and shows the environment error on the Settings page so it can be corrected.

### Upgrading existing settings

Existing SQLite settings are upgraded automatically to schema version 3. Retry waits stored in hours are converted to minutes, legacy saved host/port fields are removed because bind networking is environment-only, and the first configured Sonarr and Radarr connection is kept. Additional Sonarr/Radarr connections are dropped from settings with a warning because each service now supports one connection; historical media records are not deleted. Existing encode directories are preserved. Connection path mappings/profile overrides are converted to per-root mappings when roots are saved through the Configure dialog. Legacy `config.toml` files are no longer imported; configure fresh installations through the Settings page.

### Settings page

Open `/settings` after starting Compactarr:

- **General**: Encode Directory, FFmpeg Path, mkvpropedit Path, Skip Savings Threshold (%), Copy Before Encode (off by default; copies each source into `encode-dir` before reading it), Delete on redownload (on by default; when off, the Failed page Redownload action blocklists the old release and searches again without deleting the file or its Failed row, so the replacement overwrites it in place and the scanner requeues it fresh), a **Logs** subsection (per-category or shared log format, daily generation time, and plain/compressed retention counts; see [Log formats](#log-formats)), Scan Interval (mins), File Modification Wait (secs), File Modification Timeout (mins), Health Check Retry (mins), Health Check Retries, Encode Retry (mins), and Encode Retries. A freshly created configuration defaults to 5% savings, 30-minute retry waits, and two retries; upgraded settings preserve their values and convert legacy hour waits to minutes. Skip Savings Threshold also suppresses audio-only re-encodes: when a file's projected savings is below the threshold and its audio codecs are supported profile options (AAC, AC3, EAC3, OPUS), differences in audio codec or bitrate alone no longer trigger an encode. Unwanted audio languages and missing required downmixes are still encoded. Path fields have a server/container filesystem browser; it does not browse the computer viewing the page. Bind host and port are configured only through `COMPACTARR_HOST` and `COMPACTARR_PORT`.
- **Hardware Acceleration**: Health Checks (concurrent CPU health checks, 0–8), CPU Encoding switch and CPU Encodes (0–8), and GPU Encoding switch with GPU Type (NVIDIA NVENC, AMD VA-API, Intel QSV) and GPU Encodes (0–8). Health checks always use the CPU. Dependent controls are disabled until their switch is enabled.
- **Profiles**: Video Profiles, then Audio Profiles, then Subtitle Profiles. Cards summarize their settings and have Remove; Add opens a field-specific dialog. Each dialog saves immediately and refreshes the profile list and selectors without a page reload. Audio dialogs use 2-channel as the terminal output: only selecting 2-channel reduces all matching tracks to 2 channels; Keep 8/6 preserves that level; Downmix 8 sends 8-channel tracks to the next selected lower level (Keep 6 makes it 6 channels, otherwise 2); Downmix 6 sends 6-channel tracks to 2. Keep and Downmix are mutually exclusive per level, and a codec applies to the resulting output level.
- **Sonarr / Radarr**: One optional connection each. Save stores URL/API key and refreshes discovered root folders. Test Connection reports roots without saving. Configure opens a mapping table where each root gets a Local Directory (defaulting to the remote path), one or more Video Profiles or All, an Audio Profile, and a Subtitle Profile. There are no profile defaults: incomplete roots stay unconfigured and are not scanned.

Settings are validated before saving. Profile and root dialogs save their own operation immediately; General, Hardware, and connection forms have independent saves. Removing a profile still selected by a root folder, or a video profile referenced by queued work, is rejected.

> **Security Warning**: Authentication is not available yet. The Settings page manages Sonarr/Radarr API keys and its path browser can list directories visible to the Compactarr process/container, so do not expose Compactarr directly to untrusted networks.
>
> **Important**: When exposing Compactarr to a network (including the public internet), be aware that the connection is unprotected. For public internet exposure, we strongly recommend using [Cloudflare ZeroTrust](https://www.cloudflare.com/zerotrust/) or similar reverse proxy/tunnel solutions to provide access control, logging, and security. Without authentication or encryption, exposing the service directly can lead to unauthorized access.

## Log formats

Compactarr captures its own log records plus failed-job details into per-category segment files under `<data dir>/logs/<category>/` (beside `compactarr.db`), named `<category>-YYYYMMDD-HHMMSS.json` (JSON) or `.log` (other formats), with `.gz` appended when archived. Categories: **Main** (everything not below), **Encode** (`compactarr.pipeline.encoder`), **Health Check** (`compactarr.pipeline.health_check`), **Sonarr**/**Radarr** (arr client/refresh records tagged with the instance kind), and **Failed** (a copy of every ERROR-or-higher record, plus failed encode/health-check job details). A daily rotation at each category's configured time closes the current segment; **Generate** on the Logs page does the same on demand and downloads the closed file. Retention keeps the configured number of newest plain files, gzips the next ones up to the compressed-archive count, and deletes anything older.

The format of each category can be set independently in **Settings → General → Logs** (or one shared set for all categories with the "apply same settings" switch):

### JSON (custom Compactarr schema)

JSON logs are **one JSON object per line** (JSON Lines). This schema is Compactarr's own and is not a standard such as ECS or GELF:

| Field | Type | Description |
|---|---|---|
| `timestamp` | string | UTC time the record was emitted, ISO 8601 with a `Z` suffix, e.g. `2026-12-26T20:02:10Z` |
| `level` | string | `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL` |
| `logger` | string | Python logger name, e.g. `compactarr.pipeline.encoder` |
| `message` | string | The formatted log message |
| `exception` | string | Optional; present only when the record carries exception info — the full traceback text |

Example lines:

```json
{"timestamp": "2026-12-26T20:02:10Z", "level": "INFO", "logger": "compactarr.pipeline.scanner", "message": "Library scan complete: 3 file(s) queued"}
{"timestamp": "2026-12-26T20:03:41Z", "level": "ERROR", "logger": "compactarr.pipeline.encoder", "message": "Encode failure media_id=42 command='ffmpeg ...' exit=1 stderr=...", "exception": "Traceback (most recent call last): ..."}
```

### Syslog and CLF

The same record rendered in the other supported formats (embedded newlines are escaped as `\n` in text formats):

```text
Syslog:  Dec 26 20:02:10 compactarr[4242] INFO compactarr.pipeline.scanner: Library scan complete: 3 file(s) queued
CLF:     - - - [26/Dec/2026:20:02:10 +0000] "INFO compactarr.pipeline.scanner Library scan complete: 3 file(s) queued"
```

Syslog uses an RFC 3164-style line with the Compactarr process name and PID; CLF (Common Log Format) uses `-` host/identity fields with the level, logger, and message inside the quoted request field.

## Running Locally

From the project root:

```bash
uv sync --extra dev
COMPACTARR_DB=data/compactarr.db uv run compactarr
```

Then open [http://127.0.0.1:8383](http://127.0.0.1:8383) (API docs at `/docs`), go to **Settings**, confirm `encode-dir`/binary paths, add your Sonarr/Radarr connections and root-folder mappings, and select video/audio/subtitle profiles for their root folders. Set `COMPACTARR_HOST` or `COMPACTARR_PORT` before starting to use a different bind address, for example `COMPACTARR_HOST=0.0.0.0 COMPACTARR_PORT=8080 uv run compactarr`.

## Docker

The image `ghcr.io/harbornode-ca/compactarr` (linux/amd64) includes ffmpeg, mkvtoolnix, and VA-API drivers. It does not include your settings or media. Settings are stored in the `/data/compactarr.db` volume.

Use `compose.yml` in the project root:

```bash
mkdir -p data
```

Edit `compose.yml`:
- Set `PUID` and `PGID` environment variables to the user that owns your media (`id -u` and `id -g`). Compactarr rewrites files in place, so this user needs read and write access. The container entrypoint briefly starts as root to ensure the `/data` volume is owned by `PUID:PGID`, then drops privileges to that user before starting Compactarr.
- Set the host paths under `volumes:` for your libraries. Use container paths such as `/media/movies` and `/media/tv` in the Settings page. Fresh containers default Encode Directory to `/data/encode`, inside the persistent data volume; optionally uncomment the dedicated encode mount and select `/mnt/encode` in Settings.

Then start it:

```bash
docker compose up -d
```

Open [http://127.0.0.1:8383](http://127.0.0.1:8383), open **Settings**, and configure Sonarr/Radarr URLs, API keys, per-root mappings, and profiles. Fresh installations need no configuration file and no encode volume: Encode Directory defaults to `/data/encode`.

`compose.yml` publishes port `8383:8383`. `COMPACTARR_HOST` is the address inside the container and must remain `0.0.0.0` for Docker port forwarding; `COMPACTARR_PORT` (default `8383`) sets the container port. To change the host port, edit the `ports:` mapping, for example `"8080:8383"`; to change the container port too, set `COMPACTARR_PORT` and update both sides of the mapping. The service has no authentication yet, so restrict access with firewall rules and a TLS reverse proxy instead of publishing it on every interface.

To build the image locally instead of pulling it, run `docker compose up -d --build`. To pin a release, set `image: ghcr.io/harbornode-ca/compactarr:<version>`.

### Docker troubleshooting

If startup fails with `unable to open database file` or a `Database path is not readable/writable` error:

- With the bundled Compose file, make sure `PUID` and `PGID` are set under `environment:` and the `./data` bind mount (or named volume) is mounted at `/data`.
- With a custom Compose file, remove any `user: "UID:GID"` override and set `PUID`/`PGID` environment variables instead. The entrypoint needs to start as root briefly to fix ownership of the `/data` volume, then it drops privileges to `PUID:PGID`. If you must keep a `user:` override, chown the `/data` mount to that UID/GID on the host first.

### NVIDIA GPU passthrough

Requirements on the host:
1. A working NVIDIA driver (`nvidia-smi` runs on the host).
2. The NVIDIA Container Toolkit. Follow the [official install guide](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html), then configure Docker and restart it:
   ```bash
   sudo nvidia-ctk runtime configure --runtime=docker
   sudo systemctl restart docker
   ```
3. Confirm Docker can see the GPU: `docker run --rm --gpus all ubuntu nvidia-smi`

The `deploy.resources` block in the compose file already requests the GPU. On the Settings page set GPU type to `nvidia`. Remove the NVIDIA block from the compose file if the host has no NVIDIA GPU.

### Intel / AMD VAAPI passthrough

1. Confirm the render device exists on the host: `ls -l /dev/dri` (you should see `renderD128`).
2. Find the host's render group ID: `getent group render`. The third field is the GID, for example `110`.
3. In `compose.yml`, uncomment the `devices:` and `group_add:` entries and set `group_add` to that GID.
4. On the Settings page set GPU type to `intel` or `amd`.
5. Check from inside the container: `docker compose exec compactarr vainfo`

Only one GPU vendor can be configured at a time until v0.5 (see [Roadmap](#roadmap)).

## Development & Testing

```bash
uv sync --extra dev
uv run ruff check compactarr tests
uv run pytest -v
```

## Roadmap

### v0.7.2

- **Single Pause button**: The Dashboard's Pause Everything / Pause After Current Encode buttons and paused badge are replaced by one **Pause** button that pops up a choice of Pause Now or Pause After Current Encode. When paused the button turns red and reads **Paused** — clicking it resumes; while draining it reads **Pausing…**.

### v0.7.1

- **Failed page cleanup**: Removed the Sonarr/Radarr Refresh Failures table from the Failed page. Rescan-notification retry with backoff and full-refresh escalation still run in the background; failures are just no longer listed.

### v0.7.0

- **Pause controls**: Dashboard **Pause Everything** (immediate cancel-and-requeue of running jobs, then all scanning/dispatch halted) and **Pause After Current Encode** (running jobs finish, nothing new starts, then everything pauses) buttons sit left of Scan Libraries Now, with a **Resume** button and live paused/draining status via WebSocket; matching `POST /api/pause`, `/api/pause-after-current`, and `/api/resume` endpoints. In-memory only.
- **Delete on redownload setting**: The Failed page action is now simply **Redownload**. A new General setting, **Delete on redownload** (on by default), chooses the behavior: on deletes the failed file through Sonarr/Radarr, unlinks the local copy, and drops its row before searching again (previous behavior); off blocklists the old release and searches again while keeping the file and Failed row, so the replacement overwrites it in place and the scanner requeues it fresh.
- **Failed page status and per-stage retries**: The Failed tables show only that stage's retry count, and the Status column shows only **Failed** or **Cancelled** (tracked by a dedicated `cancelled` flag set when a job is cancelled and cleared on requeue/retry). Cancelled items offer **Requeue** instead of Retry. Active encode/health-check cards on the Dashboard and both queue pages, and every waiting queue row, have a standard Cancel button (the active-card script is cache-busted so stale copies can't hide it).
- **Logs page**: New top-navigation Logs page with Main, Encode, Health Check, Sonarr, Radarr, and Failed log tables; **Live** opens a streaming modal, **Generate** downloads everything logged since the last completed generation, and retained files have Download buttons. Formats (JSON, Syslog, CLF), daily generation time, and plain/compressed retention are configurable per category or with one shared set in Settings. The Dashboard also warns when free space falls below 10% (dismissible for 24 hours).

### v0.6.7

- **Dashboard worker cards**: Health Check and Encoder worker counts are large, bold, centered compact `N/T` values (Encoder Workers show a total with a `CPU: N/T · GPU: N/T` subtext, and the queued counts match that size), and they now update live via WebSocket instead of only on page reload.
- **API Docs button**: Moved from the top navigation to the bottom of the Settings page.
- **Clean shutdown**: Closing the server with dashboard tabs open no longer hangs waiting for WebSocket tasks; the first Ctrl+C/SIGTERM now completes lifespan cleanup (scheduler stop and database disposal) without needing a force quit.

### v0.6.6

- **Responsive table formatting**: All tables fill the window with a `1000px` minimum width and wrap long cell contents. The History table's Actions column now matches the Encodes page alignment and button layout.

### v0.6.5

- **Active job visibility**: The Dashboard shows live health-check stage progress and elapsed running time for active jobs, and the renamed **Encodes** and **Health Checks** pages show their active jobs at the top of each page with live progress, elapsed time, and Cancel actions.
- **Queue page cleanup**: Active jobs are no longer duplicated in the waiting queue tables.

### v0.6.4

- **Cancel queue jobs**: Health Check and Encode queue rows and Dashboard active cards now have a Cancel action. Cancelling an active job terminates its running FFmpeg/ffprobe subprocess and cleans up temporary staged files; cancelled items move to the Failed page with retry counters unchanged so they do not auto-retry until Retry is clicked.
- **Blocklist on Remove & Redownload**: Remove & Redownload now marks the submitted release as failed via the Sonarr/Radarr History API (adding it to the blocklist) before deleting the file and searching again, so the same release is not immediately grabbed again.

### v0.6.3

- **Radarr lookup fix**: Movie-file lookups now filter by `movieId`, fixing the HTTP 400 (`movieId or movieFileIds must be provided`) raised by Remove & Redownload on current Radarr versions.

### v0.6.2

- **Notification recovery**: Sonarr episode-file lookups use the required `seriesId` filter, failed rescan notifications escalate to one full `RefreshSeries`/`RefreshMovie` after three attempts and then stop, and the Failed page lists the 10 most recent notification failures.
- **Failed item actions**: Encode and health-check failures now offer Retry and Remove & Redownload (deletes the file through Sonarr/Radarr and searches for it again) instead of Logs/Ignore; the ignore endpoints and the UI log viewer were removed.

### v0.6.1

- **Queue page polish**: The Encode queue shows per-library projected savings cards, and the redundant cross-links between the Encode and Health Check queues were removed.

### v0.6.0

- **Theme refresh**: OVERWORLD-inspired pixel-editorial UI with switchable light and dark themes and a locally bundled Jersey 25 display font.
- **Separate queue pages**: Encode and Health Check queues have their own pages, both in the top navigation, with projected savings alongside the percentage.
- **Smarter audio skips**: Audio codec/bitrate differences below the Skip Savings Threshold no longer trigger an encode when the codecs are supported options.
- **In-place encoding**: FFmpeg reads library sources directly by default (optional Copy Before Encode), and a source changed mid-encode goes to Failed so Retry reprocesses it.

### v0.5.3

- **Simplified Docker networking**: `compose.yml` publishes `8383:8383` with `COMPACTARR_HOST`/`COMPACTARR_PORT` environment defaults, and the firewall commentary was removed because those environment variables control the bind address.
- **Security warning**: The README now states that authentication is not available and recommends Cloudflare ZeroTrust or a similar reverse proxy for public internet exposure.

### v0.5.2

- **Database-only configuration**: Removed the legacy `config.toml` example and one-time TOML importer. All settings are created and managed in the web Settings page.
- **Cleaner Compose template**: Renamed the template to `compose.yml`, removed the config-file mount, and kept example media/encode mounts commented until needed.

### v0.5.1

- **No-config container startup**: Fresh containers default Encode Directory to the writable `/data/encode` path in the persistent data volume. Invalid encode paths no longer terminate startup; they are reported on the Settings page.
- **Environment-only networking**: Bind host/port remain environment variables (`COMPACTARR_HOST`, `COMPACTARR_PORT`, default `127.0.0.1:8383`) rather than database settings. Legacy saved bind fields are removed by settings migration.
- **Compose networking defaults**: `compose.yaml` publishes on host loopback by default and documents local-only, specific-LAN-interface, and all-interface publishing choices.

### v0.5.0

- **Settings redesign**: General host/port and minute-based retry waits, CPU-only health concurrency with separate CPU/GPU encoding switches, and immediate-saving profile/root dialogs.
- **Profile management**: Video, audio, and subtitle profile cards with modal add/remove flows, language tag inputs, normalization dependencies, and selectable 8/6/2-channel audio handling.
- **Single Sonarr/Radarr connections**: Explicit per-root local mappings and profile selections with no defaults. Upgrading keeps the first configured instance and drops extras with a warning.
- **Per-root configuration**: Fixes the **All** video-profile selection so it expands to every configured video profile.
- **Secure local bind defaults**: Fresh installations default to `127.0.0.1:8383`; upgraded installations preserve port `8000`, with saved changes applied after restart unless environment overrides remain.

### v0.4.0
- **API-managed libraries**: Sonarr/Radarr root-folder discovery with path mappings and profile overrides; manual `[[library]]` config removed.
- **Database-backed settings page**: replaces runtime `config.toml`; live reload and one-time legacy import.
- **Directory/hash scanning**: tracks directories, detects size changes, recognizes same-size files via SHA-256 hashes, and queues only stable files.
- **Copy-based replacement pipeline**: copies source into `encode-dir`, encodes, stages output with a suffix, deletes old file, renames, and triggers Sonarr/Radarr rescans with retries.

### v0.3.7
- **Docker data volume permissions**: The container entrypoint briefly runs as root to fix `/data` ownership for `PUID:PGID`, then drops privileges. Named volumes and bind mounts work with any host UID/GID.
- **Database path preflight**: Startup now reports a clear error with path, UID/GID, and directory ownership/mode when the SQLite database path is not readable/writable.

### v0.3.6
- **Reprocess all skipped**: History has a top-of-page **Reprocess Skipped** button that returns all skipped files to `import-path` and restarts health checks.
- **Non-increasing video bitrate**: When a source video's current bitrate is below the matched profile target, encoding uses the source bitrate instead of increasing it.

### v0.3.5
- **Strict skip rules**: A file is skipped only when it is an MKV that passed `mkvpropedit` and meets the video bitrate, audio bitrate, and audio-language cutoffs. Skipped files move from `import-path` to `export-path` (replacing an existing destination file).
- **Reprocess action**: History rows can move a processed file back to `import-path` and restart the health check.

### v0.3.4
- **Queue bump**: Added a Bump action for waiting items in both Health Check and Encode queues to move them to the top of dispatch/display order.

### Planned
- **Authentication**: Add a login form and session management to secure the web UI, API, and Settings page.
- **arm64 Docker image**: Publish a linux/arm64 image alongside the amd64 image.
- **Simultaneous Multi-Vendor GPU Support**: Allow using more than one GPU vendor at the same time (e.g., NVIDIA NVENC alongside onboard AMD/Intel VAAPI/QSV).
