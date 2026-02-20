from __future__ import annotations

import asyncio
import base64
import hashlib
import logging
from datetime import datetime, timezone
from itertools import count

import orjson

from ticklake.config.settings import Settings
from ticklake.core.metrics import (
    CANONICAL_TICKS_TOTAL,
    PIPELINE_ERRORS_TOTAL,
    QUEUE_DEPTH,
    RAW_PACKETS_TOTAL,
    SPOOL_LAG,
)
from ticklake.core.models import CanonicalTick, Instrument, RawPacket
from ticklake.pipeline.parser import TickParser
from ticklake.pipeline.spool import SpoolWriter
from ticklake.sinks.parquet_writer import ParquetWriter
from ticklake.sinks.timescale_writer import TickWriter

logger = logging.getLogger(__name__)


class IngestionRouter:
    def __init__(
        self,
        settings: Settings,
        instruments: list[Instrument],
        spool: SpoolWriter,
        timescale: TickWriter,
        parquet: ParquetWriter,
    ) -> None:
        self.settings = settings
        self.spool = spool
        self.timescale = timescale
        self.parquet = parquet
        self.parser = TickParser({item.instrument_id: item for item in instruments})
        max_q = max(settings.ws_queue_maxsize_market, settings.ws_queue_maxsize_options)
        self.queue: asyncio.Queue[RawPacket] = asyncio.Queue(maxsize=max_q)
        self._seq = count(1)
        self._last_received_seq = 0
        self._last_committed_seq = 0
        self._stop_event = asyncio.Event()
        self._workers: list[asyncio.Task[None]] = []
        self._spool_lock = asyncio.Lock()

    async def start(self) -> None:
        self.spool.start()
        self._last_committed_seq = self.spool.load_checkpoint()
        self._last_received_seq = self._last_committed_seq
        await self.timescale.start()
        await self.parquet.start()
        await self._recover_from_spool()
        self._workers = [
            asyncio.create_task(self._worker_loop(i), name=f"router-worker-{i}")
            for i in range(max(self.settings.ingest_worker_count, 1))
        ]

    async def stop(self) -> None:
        self._stop_event.set()
        for task in self._workers:
            task.cancel()
        await asyncio.gather(*self._workers, return_exceptions=True)
        self.spool.close()
        await self.timescale.close()
        await self.parquet.close()

    async def on_packet(self, conn_id: str, payload: dict | list | str | bytes) -> None:
        seq = next(self._seq)
        recv_ts = datetime.now(timezone.utc)
        payload_store = payload
        if isinstance(payload, bytes):
            payload_bytes = payload
            payload_store = {"__binary__": base64.b64encode(payload).decode("ascii")}
        else:
            payload_bytes = _payload_bytes(payload)
        payload_hash = hashlib.blake2b(payload_bytes, digest_size=16).hexdigest()
        packet = RawPacket(
            seq_local=seq,
            recv_ts_utc=recv_ts,
            ws_conn_id=conn_id,
            payload_json=payload_store,
            payload_hash=payload_hash,
        )
        RAW_PACKETS_TOTAL.inc()
        self._last_received_seq = max(self._last_received_seq, seq)
        try:
            await asyncio.wait_for(
                self.queue.put(packet),
                timeout=max(self.settings.ws_queue_put_timeout_ms / 1000, 0.001),
            )
        except asyncio.TimeoutError:
            PIPELINE_ERRORS_TOTAL.labels(stage="queue_timeout").inc()
            await self.queue.put(packet)
        QUEUE_DEPTH.labels(queue="raw").set(self.queue.qsize())
        SPOOL_LAG.set(max(self._last_received_seq - self._last_committed_seq, 0))

    async def _recover_from_spool(self) -> None:
        checkpoint = self._last_committed_seq
        recovered_count = 0
        raw_batch: list[RawPacket] = []
        tick_batch: list[CanonicalTick] = []
        batch_size = max(self.settings.timescale_batch_size, 1)
        for packet in self.spool.iter_from(checkpoint):
            recovered_count += 1
            raw_batch.append(packet)
            tick_batch.extend(self.parser.parse(packet))
            if len(raw_batch) >= batch_size:
                await self.timescale.write_raw(raw_batch)
                await self.parquet.write_raw(raw_batch)
                if tick_batch:
                    await self.timescale.write_ticks(tick_batch)
                    await self.parquet.write_ticks(tick_batch)
                self._last_committed_seq = raw_batch[-1].seq_local
                self._last_received_seq = max(self._last_received_seq, self._last_committed_seq)
                self.spool.save_checkpoint(self._last_committed_seq)
                raw_batch.clear()
                tick_batch.clear()
        if raw_batch:
            await self.timescale.write_raw(raw_batch)
            await self.parquet.write_raw(raw_batch)
            if tick_batch:
                await self.timescale.write_ticks(tick_batch)
                await self.parquet.write_ticks(tick_batch)
            self._last_committed_seq = raw_batch[-1].seq_local
            self._last_received_seq = max(self._last_received_seq, self._last_committed_seq)
            self.spool.save_checkpoint(self._last_committed_seq)

        if recovered_count == 0:
            return
        logger.warning("recovering packets from spool: count=%d checkpoint=%d", recovered_count, checkpoint)
        SPOOL_LAG.set(max(self._last_received_seq - self._last_committed_seq, 0))

    async def _worker_loop(self, worker_id: int) -> None:
        raw_batch: list[RawPacket] = []
        tick_batch: list[CanonicalTick] = []
        flush_sec = max(self.settings.batch_flush_ms / 1000.0, 0.05)
        batch_size = max(self.settings.timescale_batch_size, 1)
        last_seq = self._last_committed_seq
        try:
            while not self._stop_event.is_set():
                try:
                    packet = await asyncio.wait_for(self.queue.get(), timeout=flush_sec)
                    async with self._spool_lock:
                        self.spool.append(packet)
                    raw_batch.append(packet)
                    parsed = self.parser.parse(packet)
                    tick_batch.extend(parsed)
                    CANONICAL_TICKS_TOTAL.inc(len(parsed))
                    QUEUE_DEPTH.labels(queue="raw").set(self.queue.qsize())
                    if len(raw_batch) >= batch_size:
                        await self._flush(raw_batch, tick_batch)
                        last_seq = raw_batch[-1].seq_local
                        raw_batch.clear()
                        tick_batch.clear()
                except asyncio.TimeoutError:
                    if raw_batch:
                        await self._flush(raw_batch, tick_batch)
                        last_seq = raw_batch[-1].seq_local
                        raw_batch.clear()
                        tick_batch.clear()
        except asyncio.CancelledError:
            if raw_batch:
                await self._flush(raw_batch, tick_batch)
                last_seq = raw_batch[-1].seq_local
            raise
        except Exception:
            PIPELINE_ERRORS_TOTAL.labels(stage=f"worker_{worker_id}").inc()
            logger.exception("router worker failed id=%d", worker_id)
            raise
        finally:
            if last_seq > self._last_committed_seq:
                async with self._spool_lock:
                    self.spool.save_checkpoint(last_seq)
                self._last_committed_seq = last_seq
                SPOOL_LAG.set(max(self._last_received_seq - self._last_committed_seq, 0))

    async def _flush(self, raw_batch: list[RawPacket], tick_batch: list[CanonicalTick]) -> None:
        await self.timescale.write_raw(raw_batch)
        await self.parquet.write_raw(raw_batch)
        if tick_batch:
            await self.timescale.write_ticks(tick_batch)
            await self.parquet.write_ticks(tick_batch)
        committed = raw_batch[-1].seq_local
        async with self._spool_lock:
            self.spool.save_checkpoint(committed)
        self._last_committed_seq = committed
        SPOOL_LAG.set(max(self._last_received_seq - self._last_committed_seq, 0))


def _payload_bytes(payload: dict | list | str) -> bytes:
    if isinstance(payload, str):
        return payload.encode("utf-8")
    return orjson.dumps(payload)
