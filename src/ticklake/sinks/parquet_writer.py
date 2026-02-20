from __future__ import annotations

import asyncio
from datetime import timezone
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.dataset as ds

from ticklake.config.settings import Settings
from ticklake.core.models import CanonicalTick, RawPacket


class ParquetWriter:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.root_raw: Path = settings.parquet_root_raw
        self.root_canonical: Path = settings.parquet_root_canonical

    async def start(self) -> None:
        self.root_raw.mkdir(parents=True, exist_ok=True)
        self.root_canonical.mkdir(parents=True, exist_ok=True)

    async def close(self) -> None:
        return None

    async def write_raw(self, packets: list[RawPacket]) -> None:
        if not packets:
            return
        rows = []
        for packet in packets:
            ts = packet.recv_ts_utc.astimezone(timezone.utc)
            rows.append(
                {
                    "seq_local": packet.seq_local,
                    "recv_ts_utc": ts,
                    "event_date": ts.date().isoformat(),
                    "connection": packet.ws_conn_id,
                    "payload_hash": packet.payload_hash,
                    "payload_json": str(packet.payload_json),
                }
            )
        table = pa.Table.from_pylist(rows)
        await asyncio.to_thread(
            ds.write_dataset,
            table,
            str(self.root_raw),
            format="parquet",
            partitioning=["event_date", "connection"],
            existing_data_behavior="overwrite_or_ignore",
            basename_template=f"part-{uuid4().hex}-{{i}}.parquet",
            file_options=ds.ParquetFileFormat().make_write_options(compression=self.settings.parquet_compression),
        )

    async def write_ticks(self, ticks: list[CanonicalTick]) -> None:
        if not ticks:
            return
        rows = []
        for tick in ticks:
            recv = tick.event_ts_recv.astimezone(timezone.utc)
            bucket = _instrument_bucket(tick.instrument_type, tick.option_type)
            rows.append(
                {
                    "event_ts_exchange": tick.event_ts_exchange,
                    "event_ts_recv": recv,
                    "event_date": recv.date().isoformat(),
                    "instrument_id": tick.instrument_id,
                    "symbol": tick.symbol,
                    "underlying": tick.underlying,
                    "instrument_type": bucket,
                    "option_type": tick.option_type,
                    "ltp": float(tick.ltp) if tick.ltp is not None else None,
                    "bid_px": float(tick.bid_px) if tick.bid_px is not None else None,
                    "ask_px": float(tick.ask_px) if tick.ask_px is not None else None,
                    "bid_qty": tick.bid_qty,
                    "ask_qty": tick.ask_qty,
                    "volume": tick.volume,
                    "oi": tick.oi,
                    "raw_packet_seq": tick.raw_packet_seq,
                    "dedupe_key": tick.dedupe_key,
                }
            )
        table = pa.Table.from_pylist(rows)
        await asyncio.to_thread(
            ds.write_dataset,
            table,
            str(self.root_canonical),
            format="parquet",
            partitioning=["event_date", "instrument_type", "underlying"],
            existing_data_behavior="overwrite_or_ignore",
            basename_template=f"part-{uuid4().hex}-{{i}}.parquet",
            file_options=ds.ParquetFileFormat().make_write_options(compression=self.settings.parquet_compression),
        )


def _instrument_bucket(instrument_type: str, option_type: str | None) -> str:
    itype = (instrument_type or "").upper()
    otype = (option_type or "").upper()
    if itype == "OPT" and otype:
        return otype
    if itype:
        return itype
    return "UNKNOWN"
