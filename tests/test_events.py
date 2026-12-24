"""Tests for EventBus shutdown behaviour and WebSocket handler disconnect handling."""

import asyncio
from types import SimpleNamespace

import pytest

from compactarr.api.routes import websocket_events
from compactarr.pipeline.events import EventBus


class FakeWebSocket:
    """Minimal WebSocket stub: records sends, blocks receive until released."""

    def __init__(self, event_bus: EventBus) -> None:
        self.app = SimpleNamespace(state=SimpleNamespace(event_bus=event_bus))
        self.sent: list[dict] = []
        self.disconnect_released = asyncio.Event()

    async def accept(self) -> None:
        pass

    async def send_json(self, message: dict) -> None:
        self.sent.append(message)

    async def receive(self) -> dict:
        await self.disconnect_released.wait()
        return {"type": "websocket.disconnect", "code": 1012}


async def _wait_until(predicate, timeout: float = 2.0) -> None:
    async def _poll() -> None:
        while not predicate():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(_poll(), timeout=timeout)


async def test_event_bus_close_wakes_blocked_subscriber():
    bus = EventBus()
    subscription = bus.subscribe()
    snapshot = await subscription.__anext__()
    assert snapshot["type"] == "snapshot"

    pending = asyncio.create_task(subscription.__anext__())
    await asyncio.sleep(0.05)
    assert not pending.done()

    bus.close()
    with pytest.raises(StopAsyncIteration):
        await asyncio.wait_for(pending, timeout=2.0)
    assert not bus._subscribers


async def test_subscribe_after_close_yields_nothing():
    bus = EventBus()
    bus.close()
    with pytest.raises(StopAsyncIteration):
        await bus.subscribe().__anext__()


async def test_websocket_handler_exits_on_disconnect_while_idle():
    bus = EventBus()
    websocket = FakeWebSocket(bus)
    task = asyncio.create_task(websocket_events(websocket))  # type: ignore[arg-type]
    try:
        await _wait_until(lambda: websocket.sent and bus._subscribers)
        assert websocket.sent[0]["type"] == "snapshot"
        assert not task.done()

        websocket.disconnect_released.set()
        await asyncio.wait_for(task, timeout=2.0)
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    assert not bus._subscribers


async def test_websocket_handler_exits_on_event_bus_close():
    bus = EventBus()
    websocket = FakeWebSocket(bus)
    task = asyncio.create_task(websocket_events(websocket))  # type: ignore[arg-type]
    try:
        await _wait_until(lambda: websocket.sent and bus._subscribers)
        assert not task.done()

        bus.close()
        await asyncio.wait_for(task, timeout=2.0)
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    assert not bus._subscribers
