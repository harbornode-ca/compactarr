# Compactarr (v0.3)

## Summary
This program converts your video library into smaller easier to stream files.

## Stack

Backend: uv, python, FastAPI
Frontend: Python (FastAPI + Jinja2 templates)
Database: SQLite
Distribution: Local Python app and Docker image on ghcr.io (v0.3: Docker Compose with NVIDIA/VAAPI GPU passthrough; v0.5: simultaneous multi-vendor GPU support e.g. NVIDIA + AMD/Intel VAAPI)
