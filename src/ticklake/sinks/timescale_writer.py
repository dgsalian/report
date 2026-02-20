from __future__ import annotations

import logging
from collections import defaultdict
from datetime import timezone
from typing import Any, Protocol

import asyncpg
import orjson

from ticklake.config.settings import Settings
from ticklake.core.metrics import DB_WRITE_LATENCY_SEC
from ticklake.core.models import CanonicalTick, RawPacket

logger = logging.getLogger(__name__)


class TickWriter(Protocol):
    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def write_raw(self, packets: list[RawPacket]) -> None: ...
    async def write_ticks(self, ticks: list[CanonicalTick]) -> None: ...


class TimescaleWriter:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.pool: asyncpg.Pool | None = None

    async def start(self) -> None:
        self.pool = await asyncpg.create_pool(
            dsn=self.settings.timescale_dsn,
            min_size=1,
            max_size=8,
            command_timeout=30,
        )
        await self._init_schema()
        logger.info("timescale connected dsn=%s", self.settings.timescale_dsn)

    async def close(self) -> None:
        if self.pool is not None:
            await self.pool.close()
            self.pool = None

    async def _init_schema(self) -> None:
        assert self.pool is not None
        ddl = """
        CREATE EXTENSION IF NOT EXISTS timescaledb;

        CREATE TABLE IF NOT EXISTS raw_packets (
            id BIGSERIAL PRIMARY KEY,
            seq_local BIGINT NOT NULL UNIQUE,
            recv_ts_utc TIMESTAMPTZ NOT NULL,
            ws_conn_id TEXT NOT NULL,
            payload_json JSONB NOT NULL,
            payload_hash TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS ticks_spot (
            id BIGSERIAL,
            event_ts_exchange TIMESTAMPTZ,
            event_ts_recv TIMESTAMPTZ NOT NULL,
            instrument_id BIGINT NOT NULL,
            symbol TEXT NOT NULL,
            underlying TEXT NOT NULL,
            instrument_type TEXT NOT NULL,
            option_type TEXT,
            ltp NUMERIC(18,6),
            bid_px NUMERIC(18,6),
            ask_px NUMERIC(18,6),
            bid_qty BIGINT,
            ask_qty BIGINT,
            volume BIGINT,
            oi BIGINT,
            raw_packet_seq BIGINT NOT NULL,
            dedupe_key TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS ticks_fut (LIKE ticks_spot INCLUDING ALL);
        CREATE TABLE IF NOT EXISTS ticks_opt_ce (LIKE ticks_spot INCLUDING ALL);
        CREATE TABLE IF NOT EXISTS ticks_opt_pe (LIKE ticks_spot INCLUDING ALL);
        """
        async with self.pool.acquire() as conn:
            await conn.execute(ddl)
            for table in ("ticks_spot", "ticks_fut", "ticks_opt_ce", "ticks_opt_pe"):
                # Existing bootstrap may have PK/UNIQUE that blocks hypertable conversion.
                await conn.execute(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {table}_pkey;")
                await conn.execute(
                    f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {table}_dedupe_key_key;"
                )
            await conn.execute(
                "SELECT create_hypertable('ticks_spot', 'event_ts_recv', if_not_exists => TRUE);"
            )
            await conn.execute(
                "SELECT create_hypertable('ticks_fut', 'event_ts_recv', if_not_exists => TRUE);"
            )
            await conn.execute(
                "SELECT create_hypertable('ticks_opt_ce', 'event_ts_recv', if_not_exists => TRUE);"
            )
            await conn.execute(
                "SELECT create_hypertable('ticks_opt_pe', 'event_ts_recv', if_not_exists => TRUE);"
            )

            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_ticks_spot_symbol_time ON ticks_spot(symbol, event_ts_recv DESC);"
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_ticks_fut_symbol_time ON ticks_fut(symbol, event_ts_recv DESC);"
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_ticks_opt_ce_symbol_time ON ticks_opt_ce(symbol, event_ts_recv DESC);"
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_ticks_opt_pe_symbol_time ON ticks_opt_pe(symbol, event_ts_recv DESC);"
            )
            await conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_ticks_spot_dedupe ON ticks_spot(dedupe_key, event_ts_recv);"
            )
            await conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_ticks_fut_dedupe ON ticks_fut(dedupe_key, event_ts_recv);"
            )
            await conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_ticks_opt_ce_dedupe ON ticks_opt_ce(dedupe_key, event_ts_recv);"
            )
            await conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_ticks_opt_pe_dedupe ON ticks_opt_pe(dedupe_key, event_ts_recv);"
            )

            retention = f"{max(self.settings.hot_retention_days, 1)} days"
            for table in ("ticks_spot", "ticks_fut", "ticks_opt_ce", "ticks_opt_pe"):
                await conn.execute(
                    f"ALTER TABLE {table} SET (timescaledb.compress, timescaledb.compress_segmentby='symbol');"
                )
                try:
                    await conn.execute(
                        f"SELECT add_compression_policy('{table}', INTERVAL '1 day', if_not_exists => TRUE);"
                    )
                except Exception:
                    logger.debug("compression policy exists for table=%s", table)
                try:
                    await conn.execute(
                        f"SELECT add_retention_policy('{table}', INTERVAL '{retention}', if_not_exists => TRUE);"
                    )
                except Exception:
                    logger.debug("retention policy exists for table=%s", table)

    async def write_raw(self, packets: list[RawPacket]) -> None:
        if not packets:
            return
        assert self.pool is not None
        values = [
            (
                p.seq_local,
                p.recv_ts_utc.astimezone(timezone.utc),
                p.ws_conn_id,
                p.payload_json if isinstance(p.payload_json, str) else orjson.dumps(p.payload_json).decode("utf-8"),
                p.payload_hash,
            )
            for p in packets
        ]
        query = """
            INSERT INTO raw_packets(seq_local, recv_ts_utc, ws_conn_id, payload_json, payload_hash)
            VALUES($1, $2, $3, $4, $5)
            ON CONFLICT (seq_local) DO NOTHING
        """
        with DB_WRITE_LATENCY_SEC.time():
            async with self.pool.acquire() as conn:
                await conn.executemany(query, values)

    async def write_ticks(self, ticks: list[CanonicalTick]) -> None:
        if not ticks:
            return
        assert self.pool is not None
        grouped: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
        for tick in ticks:
            table = _select_table(tick)
            grouped[table].append(
                (
                    tick.event_ts_exchange,
                    tick.event_ts_recv.astimezone(timezone.utc),
                    tick.instrument_id,
                    tick.symbol,
                    tick.underlying,
                    tick.instrument_type,
                    tick.option_type,
                    tick.ltp,
                    tick.bid_px,
                    tick.ask_px,
                    tick.bid_qty,
                    tick.ask_qty,
                    tick.volume,
                    tick.oi,
                    tick.raw_packet_seq,
                    tick.dedupe_key,
                )
            )

        query_template = """
            INSERT INTO {table}(
                event_ts_exchange, event_ts_recv, instrument_id, symbol, underlying,
                instrument_type, option_type, ltp, bid_px, ask_px, bid_qty, ask_qty, volume, oi,
                raw_packet_seq, dedupe_key
            )
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
            ON CONFLICT (dedupe_key, event_ts_recv) DO NOTHING
        """
        with DB_WRITE_LATENCY_SEC.time():
            async with self.pool.acquire() as conn:
                for table, rows in grouped.items():
                    await conn.executemany(query_template.format(table=table), rows)


class NoopTimescaleWriter:
    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def write_raw(self, packets: list[RawPacket]) -> None:
        return None

    async def write_ticks(self, ticks: list[CanonicalTick]) -> None:
        return None


def _select_table(tick: CanonicalTick) -> str:
    itype = (tick.instrument_type or "").upper()
    otype = (tick.option_type or "").upper()
    if itype == "SPOT":
        return "ticks_spot"
    if itype == "FUT":
        return "ticks_fut"
    if otype == "CE":
        return "ticks_opt_ce"
    if otype == "PE":
        return "ticks_opt_pe"
    if "CE" in itype:
        return "ticks_opt_ce"
    if "PE" in itype:
        return "ticks_opt_pe"
    if itype == "OPT":
        return "ticks_opt_ce"
    return "ticks_spot"
