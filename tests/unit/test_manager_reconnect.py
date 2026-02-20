"""Tests for WebSocketManager reconnection / back-off behaviour."""
from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ticklake.config.settings import Settings
from ticklake.ws.manager import ConnectionPlan, WebSocketManager


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _instrument(instrument_id: int) -> Any:
    """Minimal Instrument-like object for plans."""
    return MagicMock(instrument_id=instrument_id, exchange_segment="NSE")


def _settings(**overrides: Any) -> Settings:
    return Settings(
        DHAN_CLIENT_ID="test",
        DHAN_ACCESS_TOKEN="test",
        WS_MAX_CONNECTIONS=5,
        WS_MKT_CONNECTIONS=1,
        **overrides,
    )


def _plan() -> ConnectionPlan:
    return ConnectionPlan(connection_id="mkt-0", instruments=[_instrument(1)])


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_429_uses_cooldown() -> None:
    """On HTTP 429 the manager must sleep at least ws_http_429_cooldown_sec."""
    settings = _settings()
    plan = _plan()

    call_count = 0
    sleep_values: list[float] = []

    async def fake_connect(self: Any) -> None:  # noqa: ARG001
        nonlocal call_count
        call_count += 1
        if call_count <= 1:
            raise Exception("server rejected WebSocket connection: HTTP 429")
        # Second attempt: let the manager read one message then stop.
        return None

    msg_count = 0

    async def fake_recv(self: Any) -> bytes:  # noqa: ARG001
        nonlocal msg_count
        msg_count += 1
        if msg_count > 1:
            raise asyncio.CancelledError
        return b"ok"

    original_sleep = asyncio.sleep

    async def capture_sleep(seconds: float) -> None:
        sleep_values.append(seconds)
        await original_sleep(0)  # yield but don't actually wait

    with (
        patch("ticklake.ws.client.DhanWebSocketClient.connect", fake_connect),
        patch("ticklake.ws.client.DhanWebSocketClient.subscribe", AsyncMock()),
        patch("ticklake.ws.client.DhanWebSocketClient.recv_message", fake_recv),
        patch("ticklake.ws.client.DhanWebSocketClient.close", AsyncMock()),
        patch("asyncio.sleep", capture_sleep),
    ):
        mgr = WebSocketManager(settings, [plan], AsyncMock())
        with pytest.raises(asyncio.CancelledError):
            await mgr.start()

    # The first sleep (after the 429) should be >= ws_http_429_cooldown_sec.
    assert len(sleep_values) >= 1
    assert sleep_values[0] >= settings.ws_http_429_cooldown_sec


@pytest.mark.asyncio
async def test_rapid_failures_escalate_backoff() -> None:
    """After 3+ consecutive rapid failures the backoff escalates beyond base."""
    settings = _settings()
    plan = _plan()

    call_count = 0
    sleep_values: list[float] = []

    async def fake_connect(self: Any) -> None:  # noqa: ARG001
        nonlocal call_count
        call_count += 1
        if call_count <= 4:
            raise Exception("no close frame received or sent")
        raise asyncio.CancelledError  # stop after enough failures

    original_sleep = asyncio.sleep

    async def capture_sleep(seconds: float) -> None:
        sleep_values.append(seconds)
        await original_sleep(0)

    with (
        patch("ticklake.ws.client.DhanWebSocketClient.connect", fake_connect),
        patch("ticklake.ws.client.DhanWebSocketClient.close", AsyncMock()),
        patch("asyncio.sleep", capture_sleep),
    ):
        mgr = WebSocketManager(settings, [plan], AsyncMock())
        with pytest.raises(asyncio.CancelledError):
            await mgr.start()

    # First two sleeps use normal exponential backoff (base * jitter);
    # third and fourth should be escalated (>= base * 8).
    assert len(sleep_values) >= 3
    escalated_min = settings.ws_reconnect_base_sec * 8
    assert sleep_values[2] >= escalated_min, (
        f"Third failure sleep {sleep_values[2]:.2f}s should be >= {escalated_min}s"
    )


@pytest.mark.asyncio
async def test_sustained_connection_resets_backoff() -> None:
    """After a connection lasting > 5 s, backoff resets to base."""
    settings = _settings()
    plan = _plan()

    call_count = 0
    sleep_values: list[float] = []

    # Simulate a monotonic clock that jumps forward after enough messages.
    time_value = 1000.0

    def fake_time() -> float:
        return time_value

    msg_count = 0

    async def fake_recv(self: Any) -> bytes:  # noqa: ARG001
        nonlocal msg_count, time_value
        msg_count += 1
        if msg_count == 1:
            return b"msg1"
        # Advance clock past the 5-second threshold.
        time_value += 10.0
        if msg_count == 2:
            return b"msg2"
        # Now fail to trigger reconnect, so we can inspect the backoff.
        raise Exception("connection lost")

    reconnect_recv_count = 0

    async def fake_recv_after_reconnect(self: Any) -> bytes:  # noqa: ARG001
        nonlocal reconnect_recv_count
        reconnect_recv_count += 1
        raise asyncio.CancelledError

    connect_count = 0

    async def fake_connect(self: Any) -> None:  # noqa: ARG001
        nonlocal connect_count
        connect_count += 1

    original_sleep = asyncio.sleep

    async def capture_sleep(seconds: float) -> None:
        sleep_values.append(seconds)
        await original_sleep(0)

    recv_mock = AsyncMock(side_effect=[
        b"msg1",   # first message
        b"msg2",   # second message (clock > 5 s → resets backoff)
        Exception("connection lost"),  # triggers reconnect
    ])

    # Use a patched event loop time to control the "sustained" threshold.
    loop = asyncio.get_event_loop()
    original_time = loop.time

    with (
        patch("ticklake.ws.client.DhanWebSocketClient.connect", fake_connect),
        patch("ticklake.ws.client.DhanWebSocketClient.subscribe", AsyncMock()),
        patch("ticklake.ws.client.DhanWebSocketClient.recv_message", fake_recv),
        patch("ticklake.ws.client.DhanWebSocketClient.close", AsyncMock()),
        patch("asyncio.sleep", capture_sleep),
        patch.object(loop, "time", fake_time),
    ):
        mgr = WebSocketManager(settings, [plan], AsyncMock())
        with pytest.raises(asyncio.CancelledError):
            await mgr.start()

    # After a sustained connection the sleep should be close to base (+ jitter).
    assert len(sleep_values) >= 1
    assert sleep_values[0] < settings.ws_reconnect_base_sec + 1.0, (
        f"Post-reset sleep {sleep_values[0]:.2f}s should be near base {settings.ws_reconnect_base_sec}s"
    )
