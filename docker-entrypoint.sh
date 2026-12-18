#!/bin/sh
set -eu

if [ "$(id -u)" = "0" ]; then
    PUID="${PUID:-1000}"
    PGID="${PGID:-1000}"
    DB_PATH="${COMPACTARR_DB:-/data/compactarr.db}"
    DB_DIR="$(dirname "$DB_PATH")"

    mkdir -p "$DB_DIR"
    chown "$PUID:$PGID" "$DB_DIR"
    for db_file in "$DB_PATH" "${DB_PATH}-wal" "${DB_PATH}-shm" "${DB_PATH}-journal"; do
        if [ -e "$db_file" ]; then
            chown "$PUID:$PGID" "$db_file"
        fi
    done

    exec gosu "$PUID:$PGID" "$@"
fi

exec "$@"
