# Video Conversion Flow

## Start Up
During startup the program validates `config.toml` (syntax, unique names, and profile references), checks read/write access to `encode-dir` and each configured library's import/export directories, and verifies that `ffmpeg`, `ffprobe`, and `mkvpropedit` are executable. It then initializes SQLite, removes any orphaned temp files/folders in `encode-dir` or `*.compactarr_tmp` files in libraries, recovers any jobs left in-flight (`health_checking` / `encoding`) from an unclean shutdown, and starts the scanner and worker scheduler.

## Folder Scan
Recursively scans library folders for video files at the interval specified by `scan.time` in `config.toml`. Files are tracked in SQLite by `(file_path, file_size, mtime_ns)` rather than name alone so modified or newly added files are detected while completed or unchanged files are skipped. New or changed files are added to the health check queue (`health_pending`).

## Health Check Queue
The health check queue processes files using the `cpu.health` / `gpu.health` concurrency limits in `config.toml`. It verifies read/write access on the file, runs `mkvpropedit --add-track-statistics-tags` on `.mkv` files so stream `BPS` tags are accurate, inspects streams with `ffprobe` (recording video codec/bitrate, audio stream count, kept audio codec(s), primary audio bitrate, subtitle formats, and target subtitle availability), and runs a lightweight `ffmpeg` decode check to verify container/stream readability.

Each file is matched to the smallest configured `[[video-profile]]` for its library whose `max-width` and `max-height` fit the video. If the file exceeds all profiles, already complies with the target video codec, bitrate (`<= target-kbps`), container, audio, and subtitle profiles, is already HEVC at `<= target-kbps`, or matches the target codec with projected savings below `skip-savings-pct`, it is marked `skipped_compliant` and recorded in `encode_history` (`outcome = "skipped"`). Otherwise it moves to the encode queue (`encode_pending`) — with non-HEVC files below `target-kbps` encoded in HEVC at 90% of their current video bitrate. Failed files are moved to `health_failed` and retried after `wait.healthcheck` hours up to `retry.healthcheck` times before being marked `permanently_failed`.

## Encode Queue
The encode queue processes files using the `gpu.encodes` and `cpu.encodes` worker limits in `config.toml` (preferring GPU slots when configured and falling back to CPU if `allow-cpu.encode` is enabled). Failed encodes are moved to `encode_failed` and retried after `wait.encode` hours up to `retry.encode` times before being marked `permanently_failed`.

## Encoding
If audio normalization is enabled, a pass-1 FFmpeg `loudnorm` measurement is run per kept audio stream; normalization is applied in pass-2 only if the measured gain offset is within `normalize.max-lu`. An FFmpeg command is generated from the matched video, audio, and subtitle profiles and hardware-acceleration settings, outputting to a unique 16-character hexadecimal folder inside `encode-dir` (checked against collisions). FFmpeg `-progress pipe:1` metrics are streamed in real time to the web dashboard over `/api/ws`.

## Wrapping Up
If the output container is `mkv`, `mkvpropedit --add-track-statistics-tags` is run on the output file. The output file is copied to `<target>.compactarr_tmp` in the library's export directory (preserving relative subdirectories if `import-path` and `export-path` differ), verified non-empty, the original file is removed, and the temporary file is atomically renamed to `<original_stem>.<vid-ext>`. The 16-character hex directory is deleted, and the result (original size, new size, space saved, duration, encoder used) is recorded in SQLite `encode_history`.
