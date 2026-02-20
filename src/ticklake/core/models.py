from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any


@dataclass(slots=True, frozen=True)
class Instrument:
    instrument_id: int
    symbol: str
    trading_symbol: str
    underlying: str
    exchange_segment: str
    instrument_type: str
    option_type: str | None = None
    strike: Decimal | None = None
    expiry: date | None = None
    lot_size: int | None = None


@dataclass(slots=True)
class SubscriptionSet:
    spot: list[Instrument] = field(default_factory=list)
    futures: list[Instrument] = field(default_factory=list)
    options_ce: list[Instrument] = field(default_factory=list)
    options_pe: list[Instrument] = field(default_factory=list)

    @property
    def market(self) -> list[Instrument]:
        return [*self.spot, *self.futures]

    @property
    def options(self) -> list[Instrument]:
        return [*self.options_ce, *self.options_pe]


@dataclass(slots=True, frozen=True)
class RawPacket:
    seq_local: int
    recv_ts_utc: datetime
    ws_conn_id: str
    payload_json: dict[str, Any] | list[Any] | str
    payload_hash: str


@dataclass(slots=True, frozen=True)
class CanonicalTick:
    event_ts_exchange: datetime | None
    event_ts_recv: datetime
    instrument_id: int
    symbol: str
    underlying: str
    instrument_type: str
    option_type: str | None
    ltp: Decimal | None
    bid_px: Decimal | None
    ask_px: Decimal | None
    bid_qty: int | None
    ask_qty: int | None
    volume: int | None
    oi: int | None
    raw_packet_seq: int
    dedupe_key: str
