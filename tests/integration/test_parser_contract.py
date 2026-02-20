from __future__ import annotations

import base64
import struct
from datetime import datetime, timezone

from ticklake.core.models import Instrument, RawPacket
from ticklake.pipeline.parser import TickParser


def test_parser_contract_single_packet() -> None:
    instrument = Instrument(
        instrument_id=12345,
        symbol="ABC",
        trading_symbol="ABC",
        underlying="ABC",
        exchange_segment="NSE",
        instrument_type="SPOT",
    )
    parser = TickParser({12345: instrument})
    packet = RawPacket(
        seq_local=1,
        recv_ts_utc=datetime.now(timezone.utc),
        ws_conn_id="mkt-0",
        payload_hash="abc123",
        payload_json={
            "SecurityId": 12345,
            "LTP": "123.45",
            "BestBidPrice": "123.40",
            "BestAskPrice": "123.50",
            "Volume": "1000",
            "ExchangeTimeStamp": 1771481092,
        },
    )
    ticks = parser.parse(packet)
    assert len(ticks) == 1
    tick = ticks[0]
    assert tick.instrument_id == 12345
    assert tick.symbol == "ABC"
    assert str(tick.ltp) == "123.45"


def test_parser_contract_binary_packet() -> None:
    instrument = Instrument(
        instrument_id=12345,
        symbol="ABC",
        trading_symbol="ABC",
        underlying="ABC",
        exchange_segment="NSE",
        instrument_type="SPOT",
    )
    parser = TickParser({12345: instrument})
    payload = bytearray()
    payload.extend(struct.pack("<B", 2))
    payload.extend(struct.pack("<H", 16))
    payload.extend(struct.pack("<B", 1))
    payload.extend(struct.pack("<i", 12345))
    payload.extend(struct.pack("<f", 99.25))
    payload.extend(struct.pack("<i", 1771481092))
    packet = RawPacket(
        seq_local=2,
        recv_ts_utc=datetime.now(timezone.utc),
        ws_conn_id="mkt-0",
        payload_hash="xyz456",
        payload_json={"__binary__": base64.b64encode(bytes(payload)).decode("ascii")},
    )
    ticks = parser.parse(packet)
    assert len(ticks) == 1
    tick = ticks[0]
    assert tick.instrument_id == 12345
    assert tick.symbol == "ABC"
    assert round(float(tick.ltp), 2) == 99.25
