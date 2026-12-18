# Compactarr

Compactarr is an automated video library compaction service that scans your media libraries, validates file health, normalizes audio, transcodes video to smaller streamable formats using CPU or GPU hardware acceleration, and provides a built-in web dashboard for monitoring queues, failed jobs, and storage savings.

## Features

- **Automated Library Scanning**: Periodically scans configured library directories recursively, tracking `(file_path, file_size, mtime_ns)` in SQLite to detect new or modified files without re-processing completed ones.
- **Copy-Aware Queuing**: New or changed files show as **Pending** until their size and mtime stop changing for a configurable window (default 5 seconds), then move to **Queued** for health checks and **Processing** while the check runs. A file that keeps changing for longer than the timeout (default 30 minutes) moves to the Health Check Failed list.
- **Health Check Pipeline**: Verifies file read/write access, updates `.mkv` track statistics/metadata via `mkvpropedit`, inspects streams with `ffprobe` (recording extended video/audio/subtitle metadata), and runs a lightweight `ffmpeg` decode check. A file is skipped only when it is an MKV that passed `mkvpropedit` and meets the video bitrate, audio bitrate, and audio-language cutoffs; skipped files are moved to `export-path` when separate import/export folders are configured. Non-MKV files and files that fail `mkvpropedit` or any cutoff are encoded or sent to Health Check Failed.
- **Flexible Encoding**: Supports CPU (`libx264`, `libx265`, `libsvtav1`), NVIDIA NVENC, Intel QSV, and AMD VAAPI; VBR/CBR rate control; 10-bit and HDR preservation; 8ch→6ch / 6ch→2ch audio downmixing; 2-pass `loudnorm` with configurable max-gain cap; language-based audio/subtitle filtering; and never increases video bitrate when the source is already below the profile target.
- **Safe File Replacement**: Encodes into a unique 16-character hexadecimal folder inside `encode-dir`, copies to a `.compactarr_tmp` file in the library directory, verifies non-empty output, removes the original, and atomically renames into place.
- **Built-in Web UI & API**: FastAPI + Jinja2 web interface with live WebSocket encode progress, queue inspection, failed-job log viewer with Retry/Ignore actions, encode history with a Reprocess action that returns processed files to `import-path` for another pass, and Swagger docs at `/docs`.

## Prerequisites (Debian / Ubuntu)

Install the required media tools and `uv`:

```bash
sudo apt update && sudo apt install -y ffmpeg mkvtoolnix
```

*(Optional for Intel/AMD VAAPI hardware acceleration: `sudo apt install -y vainfo intel-media-va-driver mesa-va-drivers`.)*

## Configuration

Copy the example config to create your own (`config.toml` is git-ignored, so your personal settings stay local):

```bash
cp config.example.toml config.toml
```

Then edit `config.toml` in the project root:

- `[general]`: `host`, `port`, `encode-dir`, binary paths (`ffmpeg-path`, `mkvpropedit-path`), scan interval (`scan.time`), retry waits (`wait.healthcheck`, `wait.encode`), retry limits (`retry.healthcheck`, `retry.encode`), and copy detection (`stability.window-seconds`, default `5`, and `stability.timeout-minutes`, default `30`). `skip-savings-pct` is retained for config compatibility but no longer controls skip decisions.
- `[hardware-accel]`: `gpu-type` (`nvidia`, `intel`, `amd`), CPU/GPU allow flags, and worker concurrency limits.
- `[[library]]`: Library `name` (alphanumeric `A-Z`, `a-z`, `0-9`), `path` (or separate `import-path` and `export-path`), and `profile.vid` (single name, array of names, or `"auto"`), `profile.snd`, `profile.sub`.
  - **In-place (`path`)**: Scans and replaces files in the same directory.
  - **Separate folders (`import-path` + `export-path`)**: Scans `import-path`, writes encoded outputs to `export-path` (preserving relative subdirectories), verifies the output, and removes the original from `import-path`. You can omit `path` when both `import-path` and `export-path` are specified.
- `[[video-profile]]`, `[[audio-profile]]`, `[[subtitle-profile]]`: Transcode, normalization, and stream-retention rules.

## Running Locally

From the project root:

```bash
uv run compactarr
```

Then open [http://127.0.0.1:8000](http://127.0.0.1:8000) (API docs at `/docs`).

Environment variables (optional):
- `COMPACTARR_CONFIG`: Path to `config.toml` (defaults to `./config.toml` or `../config.toml`)
- `COMPACTARR_DB`: Path to SQLite database (defaults to `data/compactarr.db`)
- `COMPACTARR_HOST`: Bind host (defaults to `127.0.0.1`)
- `COMPACTARR_PORT`: Bind port (defaults to `8000`)

## Docker

The image `ghcr.io/harbornode-ca/compactarr` (linux/amd64) includes ffmpeg, mkvtoolnix, and VA-API drivers. It does not include your config or media. Hardware encoders are provided by the host through passthrough, described below.

Use `docker-compose.yml` in the project root. Before the first start, set up your config and data folders:

```bash
cp config.example.toml config.toml
mkdir -p data
```

Edit `config.toml` for the container:
- `encode-dir` must be `/mnt/encode` (the path mounted in the compose file).
- Each `[[library]]` `path` (or `import-path` / `export-path`) must use the container path, for example `/media/movies`.

Edit `docker-compose.yml`:
- Set `PUID` and `PGID` environment variables to the user that owns your media (`id -u` and `id -g`). Compactarr rewrites files in place, so this user needs read and write access. The container entrypoint briefly starts as root to ensure the `/data` volume is owned by `PUID:PGID`, then drops privileges to that user before starting Compactarr.
- Set the host paths under `volumes:` for your libraries and encode directory.

Then start it:

```bash
docker compose up -d
```

Open [http://127.0.0.1:8000](http://127.0.0.1:8000). Inside the container, `COMPACTARR_HOST=0.0.0.0` is set, so the port is reachable from your network. Authentication is not available until v0.4, so do not expose the port beyond your LAN. To build the image locally instead of pulling it, run `docker compose up -d --build`. To pin a release, set `image: ghcr.io/harbornode-ca/compactarr:0.3.7`.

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

The `deploy.resources` block in `docker-compose.yml` already requests the GPU. In `config.toml`, set `gpu-type = "nvidia"`. Remove the NVIDIA block from the compose file if the host has no NVIDIA GPU.

### Intel / AMD VAAPI passthrough

1. Confirm the render device exists on the host: `ls -l /dev/dri` (you should see `renderD128`).
2. Find the host's render group ID: `getent group render`. The third field is the GID, for example `110`.
3. In `docker-compose.yml`, uncomment the `devices:` and `group_add:` entries and set `group_add` to that GID.
4. In `config.toml`, set `gpu-type = "intel"` or `gpu-type = "amd"`.
5. Check from inside the container: `docker compose exec compactarr vainfo`

Only one GPU vendor can be configured at a time until v0.5 (see [Roadmap](#roadmap)).

## Development & Testing

```bash
uv sync --extra dev
uv run ruff check compactarr tests
uv run pytest -v
```

## Roadmap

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

### v0.4 (Planned)
- **Authentication**: Add a login form and session management to secure the web UI and API.
- **arm64 Docker image**: Publish a linux/arm64 image alongside the amd64 image.

### v0.5 (Planned)
- **Simultaneous Multi-Vendor GPU Support**: Allow using more than one GPU vendor at the same time (e.g., NVIDIA NVENC alongside onboard AMD/Intel VAAPI/QSV) without requiring multi-card selection within the same vendor.
