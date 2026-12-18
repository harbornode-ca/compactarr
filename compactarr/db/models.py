"""SQLAlchemy ORM models for Compactarr."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum

from sqlalchemy import BigInteger, DateTime, Float, ForeignKey, Integer, String, Text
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

    health_retries: Mapped[int] = mapped_column(Integer, default=0)
    encode_retries: Mapped[int] = mapped_column(Integer, default=0)
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    bumped_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )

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
