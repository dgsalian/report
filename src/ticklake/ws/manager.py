from __future__ import annotations

import asyncio
import logging
import math
import random
from dataclasses import dataclass
from typing import Awaitable, Callable

from ticklake.config.settings import Settings
from ticklake.core.metrics import WS_RECONNECTS_TOTAL
from ticklake.core.models import Instrument, SubscriptionSet
from ticklake.ws.client import DhanWebSocketClient

try:
    from websockets.exceptions import ConnectionClosedError
except ImportError:  # pragma: no cover
    ConnectionClosedError = None  # type: ignore[misc,assignment]

logger = logging.getLogger(__name__)

PacketHandler = Callable[[str, dict | list | str | bytes], Awaitable[None]]


@dataclass(slots=True)
class ConnectionPlan:
    connection_id: str
    instruments: list[Instrument]


def _stable_shard(instrument_id: int, shards: int) -> int:
    return instrument_id % shards


def build_connection_plans(subscription_set: SubscriptionSet, settings: Settings) -> list[ConnectionPlan]:
    plans: list[ConnectionPlan] = [
        ConnectionPlan(connection_id="mkt-0", instruments=subscription_set.market)
    ]

    if not subscription_set.options:
        return plans

    max_per_connection = max(settings.ws_max_instruments_per_connection, 1)
    required_shards = max(1, math.ceil(len(subscription_set.options) / max_per_connection))
    option_shards = max(1, min(settings.option_socket_count, required_shards))
    shard_map: dict[int, list[Instrument]] = {idx: [] for idx in range(option_shards)}
    for item in subscription_set.options:
        shard_map[_stable_shard(item.instrument_id, option_shards)].append(item)
    for idx in range(option_shards):
        plans.append(ConnectionPlan(connection_id=f"opt-{idx}", instruments=shard_map[idx]))
    return plans


class WebSocketManager:
    def __init__(self, settings: Settings, plans: list[ConnectionPlan], packet_handler: PacketHandler) -> None:
        self.settings = settings
        self.plans = plans
        self.packet_handler = packet_handler
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        stagger_sec = max(self.settings.ws_start_stagger_ms, 0) / 1000.0
        self._tasks = [
            asyncio.create_task(self._run_plan(plan, initial_delay=idx * stagger_sec), name=plan.connection_id)
            for idx, plan in enumerate(self.plans)
        ]
        await asyncio.gather(*self._tasks)

    async def stop(self) -> None:
        self._stop_event.set()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _run_plan(self, plan: ConnectionPlan, initial_delay: float = 0.0) -> None:
        if initial_delay:
            await asyncio.sleep(initial_delay)
        backoff = self.settings.ws_reconnect_base_sec
        consecutive_failures = 0
        while not self._stop_event.is_set():
            client = DhanWebSocketClient(settings=self.settings, connection_id=plan.connection_id)
            try:
                await client.connect()
                await client.subscribe(plan.instruments)
                connected_at = asyncio.get_event_loop().time()
                while not self._stop_event.is_set():
                    payload = await client.recv_message()
                    await self.packet_handler(plan.connection_id, payload)
                    # Reset backoff only after a sustained connection (> 5 s).
                    if asyncio.get_event_loop().time() - connected_at > 5.0:
                        backoff = self.settings.ws_reconnect_base_sec
                        consecutive_failures = 0
            except asyncio.CancelledError:
                await client.close()
                raise
            except Exception as exc:
                consecutive_failures += 1
                WS_RECONNECTS_TOTAL.labels(connection=plan.connection_id).inc()
                # Extract close code/reason when available for diagnostics.
                close_info = ""
                if ConnectionClosedError is not None and isinstance(exc, ConnectionClosedError):
                    close_info = f" close_code={exc.rcvd.code if exc.rcvd else 'none'} reason={exc.rcvd.reason if exc.rcvd else 'none'}"
                logger.warning(
                    "websocket error connection=%s error=%s%s",
                    plan.connection_id, exc, close_info,
                )
                await client.close()
                sleep_for = min(backoff, self.settings.ws_reconnect_max_sec)
                if "429" in str(exc):
                    # Respect provider throttling window before retrying.
                    sleep_for = max(sleep_for, float(self.settings.ws_http_429_cooldown_sec))
                elif consecutive_failures >= 3:
                    # Rapid failures likely indicate server-side throttling
                    # even if the error is not an explicit 429.
                    sleep_for = max(sleep_for, self.settings.ws_reconnect_base_sec * 8)
                sleep_for += random.uniform(0, 0.4)
                await asyncio.sleep(sleep_for)
                backoff = min(backoff * 2, self.settings.ws_reconnect_max_sec)
