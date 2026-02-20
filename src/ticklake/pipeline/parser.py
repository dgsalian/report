from __future__ import annotations

import base64
import hashlib
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from ticklake.core.models import CanonicalTick, Instrument, RawPacket
from ticklake.pipeline.binary_decoder import decode_marketfeed_binary


def _parse_ts(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        if value > 1_000_000_000_000:
            return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
        return datetime.fromtimestamp(value, tz=timezone.utc)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.isdigit():
            return _parse_ts(int(text))
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except ValueError:
            return None
    return None


def _as_decimal(value: Any) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        return Decimal(str(value))
    except Exception:
        return None


def _as_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except Exception:
        try:
            return int(float(str(value)))
        except Exception:
            return None


def _extract_records(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for key in ("data", "Data", "ticks", "Ticks"):
            value = payload.get(key)
            if isinstance(value, list):
                return [item for item in value if isinstance(item, dict)]
        return [payload]
    return []


class TickParser:
    def __init__(self, instruments_by_id: dict[int, Instrument]) -> None:
        self.instruments_by_id = instruments_by_id

    def parse(self, packet: RawPacket) -> list[CanonicalTick]:
        if isinstance(packet.payload_json, dict) and "__binary__" in packet.payload_json:
            return self._parse_binary(packet)

        rows: list[CanonicalTick] = []
        for record in _extract_records(packet.payload_json):
            tick = self._record_to_tick(packet, record)
            if tick is not None:
                rows.append(tick)
        return rows

    def _parse_binary(self, packet: RawPacket) -> list[CanonicalTick]:
        encoded = packet.payload_json.get("__binary__")
        if not isinstance(encoded, str):
            return []
        try:
            payload = base64.b64decode(encoded)
        except Exception:
            return []
        record = decode_marketfeed_binary(payload)
        if record is None:
            return []
        tick = self._record_to_tick(packet, record)
        return [tick] if tick is not None else []

    def _record_to_tick(self, packet: RawPacket, record: dict[str, Any]) -> CanonicalTick | None:
        instrument_id = _as_int(
            record.get("SecurityId")
            or record.get("securityId")
            or record.get("security_id")
            or record.get("instrument_id")
            or record.get("token")
        )
        if instrument_id is None:
            return None
        instrument = self.instruments_by_id.get(instrument_id)
        symbol = instrument.symbol if instrument else f"ID_{instrument_id}"
        underlying = instrument.underlying if instrument else symbol
        instrument_type = instrument.instrument_type if instrument else "UNKNOWN"
        option_type = instrument.option_type if instrument else None

        exchange_ts = _parse_ts(
            record.get("ExchangeTimeStamp")
            or record.get("exchange_timestamp")
            or record.get("LastTradeTime")
            or record.get("timestamp")
        )
        ltp = _as_decimal(record.get("LTP") or record.get("ltp") or record.get("last_price"))
        bid_px = _as_decimal(record.get("BestBidPrice") or record.get("bid") or record.get("bid_price"))
        ask_px = _as_decimal(record.get("BestAskPrice") or record.get("ask") or record.get("ask_price"))
        bid_qty = _as_int(
            record.get("BestBidQty") or record.get("BidQuantity") or record.get("TotalBuyQuantity")
        )
        ask_qty = _as_int(
            record.get("BestAskQty") or record.get("AskQuantity") or record.get("TotalSellQuantity")
        )
        volume = _as_int(record.get("Volume") or record.get("volume"))
        oi = _as_int(record.get("OI") or record.get("OpenInterest") or record.get("oi"))

        dedupe_seed = f"{packet.payload_hash}|{instrument_id}|{exchange_ts}|{ltp}|{packet.recv_ts_utc.isoformat()}"
        dedupe_key = hashlib.blake2b(dedupe_seed.encode("utf-8"), digest_size=16).hexdigest()
        return CanonicalTick(
            event_ts_exchange=exchange_ts,
            event_ts_recv=packet.recv_ts_utc,
            instrument_id=instrument_id,
            symbol=symbol,
            underlying=underlying,
            instrument_type=instrument_type,
            option_type=option_type,
            ltp=ltp,
            bid_px=bid_px,
            ask_px=ask_px,
            bid_qty=bid_qty,
            ask_qty=ask_qty,
            volume=volume,
            oi=oi,
            raw_packet_seq=packet.seq_local,
            dedupe_key=dedupe_key,
        )
