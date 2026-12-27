"""In-memory pub/sub event bus for real-time WebSocket updates."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any


@dataclass
class EventBus:
    """Broadcasts pipeline events and live encode progress to connected WebSocket clients."""

    _subscribers: set[asyncio.Queue[dict[str, Any] | None]] = field(default_factory=set)
    _closed: bool = False
    active_progress: dict[int, dict[str, Any]] = field(default_factory=dict)
    active_health: dict[int, dict[str, Any]] = field(default_factory=dict)
    pause_state: str = "running"

    async def publish(self, event_type: str, payload: dict[str, Any]) -> None:
        message = {"type": event_type, "payload": payload}
        media_id = payload.get("media_file_id")
        if event_type == "encode_started" and media_id is not None:
            self.active_progress[int(media_id)] = payload
        elif event_type == "encode_progress" and media_id is not None:
            existing = self.active_progress.get(int(media_id), {})
            self.active_progress[int(media_id)] = {**existing, **payload}
        elif event_type == "encode_finished" and media_id is not None:
            self.active_progress.pop(int(media_id), None)
        elif event_type == "health_started" and media_id is not None:
            self.active_health[int(media_id)] = payload
        elif event_type == "health_progress" and media_id is not None:
            existing = self.active_health.get(int(media_id), {})
            self.active_health[int(media_id)] = {**existing, **payload}
        elif event_type == "health_finished" and media_id is not None:
            self.active_health.pop(int(media_id), None)
        elif event_type == "pause_state_changed":
            self.pause_state = str(payload.get("pause_state") or "running")

        if self._closed:
            return

        dead: list[asyncio.Queue[dict[str, Any] | None]] = []
        for queue in list(self._subscribers):
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                queue.put_nowait(message)
            except asyncio.QueueFull:
                dead.append(queue)
        for q in dead:
            self._subscribers.discard(q)

    def close(self) -> None:
        """Wake every subscriber so blocked ``subscribe()`` generators exit promptly."""
        if self._closed:
            return
        self._closed = True
        for queue in list(self._subscribers):
            try:
                queue.put_nowait(None)
            except asyncio.QueueFull:
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                try:
                    queue.put_nowait(None)
                except asyncio.QueueFull:
                    pass

    async def subscribe(self) -> AsyncIterator[dict[str, Any]]:
        if self._closed:
            return
        queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(maxsize=256)
        self._subscribers.add(queue)
        try:
            yield {
                "type": "snapshot",
                "payload": {
                    "active_progress": list(self.active_progress.values()),
                    "active_health": list(self.active_health.values()),
                    "pause_state": self.pause_state,
                },
            }
            while not self._closed:
                message = await queue.get()
                if message is None:
                    return
                yield message
        finally:
            self._subscribers.discard(queue)
