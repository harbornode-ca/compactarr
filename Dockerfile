FROM python:3.14-slim-trixie

ENV PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    # Optional path used only for one-time legacy config.toml import.
    COMPACTARR_CONFIG=/config/config.toml \
    COMPACTARR_DB=/data/compactarr.db \
    COMPACTARR_ENCODE_DIR=/data/encode \
    COMPACTARR_HOST=0.0.0.0 \
    COMPACTARR_PORT=8383 \
    PUID=1000 \
    PGID=1000

RUN apt-get update \
    && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends \
        ffmpeg \
        gosu \
        mkvtoolnix \
        libva2 \
        libva-drm2 \
        mesa-va-drivers \
        intel-media-va-driver \
        vainfo \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /config /data \
    && python -m pip uninstall -y pip setuptools

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-install-project

COPY compactarr ./compactarr
RUN uv sync --locked

COPY docker-entrypoint.sh /usr/local/bin/compactarr-entrypoint
RUN chmod +x /usr/local/bin/compactarr-entrypoint

EXPOSE 8383

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8383/health', timeout=4)"

ENTRYPOINT ["/usr/local/bin/compactarr-entrypoint"]
CMD ["compactarr"]
