from __future__ import annotations

import struct

from ticklake.pipeline.binary_decoder import decode_marketfeed_binary


def test_decode_ticker_binary_packet() -> None:
    packet = bytearray()
    packet.extend(struct.pack("<B", 2))  # response code
    packet.extend(struct.pack("<H", 16))  # message length
    packet.extend(struct.pack("<B", 1))  # exchange segment
    packet.extend(struct.pack("<i", 12345))  # security id
    packet.extend(struct.pack("<f", 123.45))  # ltp
    packet.extend(struct.pack("<i", 1771481092))  # ltt

    decoded = decode_marketfeed_binary(bytes(packet))
    assert decoded is not None
    assert decoded["ResponseCode"] == 2
    assert decoded["SecurityId"] == 12345
    assert round(decoded["LTP"], 2) == 123.45
    assert decoded["LastTradeTime"] == 1771481092
