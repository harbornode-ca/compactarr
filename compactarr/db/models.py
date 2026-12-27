"""SQLAlchemy ORM models for Compactarr."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utcnow() -> datetime:
    return datetime.now(UTC)


class FileStatus(StrEnum):
    FILE_PENDING = "file_pending"
    HEALTH_PENDING = "health_pending"
    HEALTH_CHECKING = "health_checking"
    HEALTH_FAILED = "health_failed"
    ENCODE_PENDING = "encode_pending"
    ENCODING = "encoding"
    ENCODE_FAILED = "encode_failed"
    PERMANENTLY_FAILED = "permanently_failed"
    COMPLETED = "completed"
    SKIPPED_COMPLIANT = "skipped_compliant"
    IGNORED = "ignored"


class Base(DeclarativeBase):
    pass


class MediaFile(Base):
    __tablename__ = "media_files"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    library_name: Mapped[str] = mapped_column(String(64), index=True)
    file_path: Mapped[str] = mapped_column(String(2048), unique=True, index=True)
    file_size: Mapped[int] = mapped_column(BigInteger)
    mtime_ns: Mapped[int] = mapped_column(BigInteger)

    status: Mapped[str] = mapped_column(
        String(32), default=FileStatus.FILE_PENDING.value, index=True
    )
    pending_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    stable_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    matched_video_profile: Mapped[str | None] = mapped_column(String(64), nullable=True)
    projected_size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    probe_metadata_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    content_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)

    health_retries: Mapped[int] = mapped_column(Integer, default=0)
    encode_retries: Mapped[int] = mapped_column(Integer, default=0)
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    bumped_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )
    cancelled: Mapped[bool] = mapped_column(Boolean, default=False)
    arr_refresh_pending: Mapped[bool] = mapped_column(Boolean, default=False)
    arr_refresh_attempts: Mapped[int] = mapped_column(Integer, default=0)
    arr_refresh_next_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    arr_refresh_error: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )

    logs: Mapped[list[JobLog]] = relationship(
        back_populates="media_file", cascade="all, delete-orphan"
    )
    history_entries: Mapped[list[EncodeHistory]] = relationship(
        back_populates="media_file", cascade="all, delete-orphan"
    )


class EncodeHistory(Base):
    __tablename__ = "encode_history"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    media_file_id: Mapped[int] = mapped_column(
        ForeignKey("media_files.id", ondelete="CASCADE"), index=True
    )
    library_name: Mapped[str] = mapped_column(String(64), index=True)
    original_path: Mapped[str] = mapped_column(String(2048))
    output_path: Mapped[str] = mapped_column(String(2048))
    video_profile: Mapped[str] = mapped_column(String(64))
    original_size_bytes: Mapped[int] = mapped_column(BigInteger)
    new_size_bytes: Mapped[int] = mapped_column(BigInteger)
    space_saved_bytes: Mapped[int] = mapped_column(BigInteger)
    duration_seconds: Mapped[float] = mapped_column(Float)
    encoder_used: Mapped[str] = mapped_column(String(64))
    outcome: Mapped[str] = mapped_column(String(32), default="encoded")
    completed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, index=True
    )

    media_file: Mapped[MediaFile] = relationship(back_populates="history_entries")


class JobLog(Base):
    __tablename__ = "job_logs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    media_file_id: Mapped[int] = mapped_column(
        ForeignKey("media_files.id", ondelete="CASCADE"), index=True
    )
    stage: Mapped[str] = mapped_column(String(32))
    command: Mapped[str] = mapped_column(Text)
    exit_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    stderr_tail: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)

    media_file: Mapped[MediaFile] = relationship(back_populates="logs")


class LibraryDirectory(Base):
    __tablename__ = "library_directories"
    __table_args__ = (UniqueConstraint("library_name", "path", name="uq_library_directory"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    library_name: Mapped[str] = mapped_column(String(128), index=True)
    path: Mapped[str] = mapped_column(String(2048))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class ArrRootFolder(Base):
    __tablename__ = "arr_root_folders"
    __table_args__ = (
        UniqueConstraint("kind", "instance_name", "remote_path", name="uq_arr_root_folder"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    kind: Mapped[str] = mapped_column(String(16))
    instance_name: Mapped[str] = mapped_column(String(64))
    remote_path: Mapped[str] = mapped_column(String(2048))
    remote_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    synced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class DashboardNotice(Base):
    """Singleton UI notice state (e.g. dismissed disk-space warning)."""

    __tablename__ = "dashboard_notices"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    disk_dismissed_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )


class AppSetting(Base):
    __tablename__ = "settings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    schema_version: Mapped[int] = mapped_column(Integer, default=1)
    data: Mapped[str] = mapped_column(Text)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )
