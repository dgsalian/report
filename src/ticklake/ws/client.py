from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from urllib.parse import urlencode

import orjson
import websockets
from websockets.asyncio.client import ClientConnection

from ticklake.config.settings import Settings
from ticklake.core.models import Instrument

logger = logging.getLogger(__name__)


class DhanWebSocketClient:
    def __init__(self, settings: Settings, connection_id: str) -> None:
        self.settings = settings
        self.connection_id = connection_id
        self._ws: ClientConnection | None = None

    async def connect(self) -> None:
        if not self.settings.dhan_access_token:
            raise ValueError("DHAN_ACCESS_TOKEN is required for websocket connection")
        if not self.settings.dhan_client_id:
            raise ValueError("DHAN_CLIENT_ID is required for websocket connection")
        query = urlencode(
            {
                "version": self.settings.dhan_market_feed_version,
                "token": self.settings.dhan_access_token,
                "clientId": self.settings.dhan_client_id,
                "authType": self.settings.dhan_market_feed_auth_type,
            }
        )
        ws_url = f"{self.settings.dhan_market_feed_wss}?{query}"
        self._ws = await websockets.connect(
            ws_url,
            open_timeout=20,
            ping_interval=20,
            ping_timeout=20,
            close_timeout=10,
            max_size=None,
        )
        logger.info("websocket connected: %s", self.connection_id)

    async def close(self) -> None:
        if self._ws is not None:
            await self._ws.close()
            self._ws = None

    async def send_json(self, payload: dict) -> None:
        if self._ws is None:
            raise RuntimeError("websocket is not connected")
        await self._ws.send(orjson.dumps(payload))

    async def subscribe(self, instruments: Sequence[Instrument]) -> None:
        if not instruments:
            return
        # Dhan v2 market feed limits one subscription packet to <= 100 instruments.
        batch_size = min(100, self.settings.ws_max_instruments_per_connection)
        batch_delay_sec = max(self.settings.ws_subscribe_batch_delay_ms, 0) / 1000.0
        for start in range(0, len(instruments), batch_size):
            batch = instruments[start : start + batch_size]
            payload = {
                "RequestCode": self.settings.ws_request_code,
                "InstrumentCount": len(batch),
                "InstrumentList": [
                    {"ExchangeSegment": item.exchange_segment, "SecurityId": str(item.instrument_id)}
                    for item in batch
                ],
            }
            await self.send_json(payload)
            if batch_delay_sec:
                await asyncio.sleep(batch_delay_sec)
        logger.info("subscription sent: %s instruments=%d", self.connection_id, len(instruments))

    async def recv_message(self) -> dict | list | str | bytes:
        if self._ws is None:
            raise RuntimeError("websocket is not connected")
        packet = await self._ws.recv()
        if isinstance(packet, bytes):
            return packet
        if isinstance(packet, str):
            try:
                return orjson.loads(packet)
            except orjson.JSONDecodeError:
                return packet
        return str(packet)
