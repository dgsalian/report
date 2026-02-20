from __future__ import annotations

import struct
from typing import Any


def decode_marketfeed_binary(packet: bytes) -> dict[str, Any] | None:
    if len(packet) < 8:
        return None

    response_code = packet[0]
    message_length = int.from_bytes(packet[1:3], byteorder="little", signed=False)
    exchange_segment_code = packet[3]
    security_id = int.from_bytes(packet[4:8], byteorder="little", signed=True)
    base: dict[str, Any] = {
        "ResponseCode": response_code,
        "MessageLength": message_length,
        "ExchangeSegmentCode": exchange_segment_code,
        "SecurityId": security_id,
    }

    if response_code == 2 and len(packet) >= 16:
        base["LTP"] = struct.unpack_from("<f", packet, 8)[0]
        base["LastTradeTime"] = struct.unpack_from("<i", packet, 12)[0]
        return base

    if response_code == 4 and len(packet) >= 62:
        base["LTP"] = struct.unpack_from("<f", packet, 8)[0]
        base["LTQ"] = struct.unpack_from("<h", packet, 12)[0]
        base["LastTradeTime"] = struct.unpack_from("<i", packet, 14)[0]
        base["ATP"] = struct.unpack_from("<f", packet, 18)[0]
        base["Volume"] = struct.unpack_from("<i", packet, 22)[0]
        base["TotalSellQuantity"] = struct.unpack_from("<i", packet, 26)[0]
        base["TotalBuyQuantity"] = struct.unpack_from("<i", packet, 30)[0]
        base["DayOpen"] = struct.unpack_from("<f", packet, 46)[0]
        base["DayClose"] = struct.unpack_from("<f", packet, 50)[0]
        base["DayHigh"] = struct.unpack_from("<f", packet, 54)[0]
        base["DayLow"] = struct.unpack_from("<f", packet, 58)[0]
        return base

    if response_code == 5 and len(packet) >= 12:
        base["OI"] = struct.unpack_from("<i", packet, 8)[0]
        return base

    if response_code == 6 and len(packet) >= 16:
        base["PrevClose"] = struct.unpack_from("<f", packet, 8)[0]
        base["PrevOI"] = struct.unpack_from("<i", packet, 12)[0]
        return base

    if response_code == 8 and len(packet) >= 162:
        base["LTP"] = struct.unpack_from("<f", packet, 8)[0]
        base["LTQ"] = struct.unpack_from("<h", packet, 12)[0]
        base["LastTradeTime"] = struct.unpack_from("<i", packet, 14)[0]
        base["ATP"] = struct.unpack_from("<f", packet, 18)[0]
        base["Volume"] = struct.unpack_from("<i", packet, 22)[0]
        base["TotalSellQuantity"] = struct.unpack_from("<i", packet, 26)[0]
        base["TotalBuyQuantity"] = struct.unpack_from("<i", packet, 30)[0]
        base["OI"] = struct.unpack_from("<i", packet, 34)[0]
        base["HighestOI"] = struct.unpack_from("<i", packet, 38)[0]
        base["LowestOI"] = struct.unpack_from("<i", packet, 42)[0]
        base["DayOpen"] = struct.unpack_from("<f", packet, 46)[0]
        base["DayClose"] = struct.unpack_from("<f", packet, 50)[0]
        base["DayHigh"] = struct.unpack_from("<f", packet, 54)[0]
        base["DayLow"] = struct.unpack_from("<f", packet, 58)[0]
        depth = []
        for level in range(5):
            off = 62 + level * 20
            depth.append(
                {
                    "BidQuantity": struct.unpack_from("<i", packet, off)[0],
                    "AskQuantity": struct.unpack_from("<i", packet, off + 4)[0],
                    "BidOrders": struct.unpack_from("<h", packet, off + 8)[0],
                    "AskOrders": struct.unpack_from("<h", packet, off + 10)[0],
                    "BidPrice": struct.unpack_from("<f", packet, off + 12)[0],
                    "AskPrice": struct.unpack_from("<f", packet, off + 16)[0],
                }
            )
        base["MarketDepth"] = depth
        if depth:
            base["BestBidPrice"] = depth[0]["BidPrice"]
            base["BestAskPrice"] = depth[0]["AskPrice"]
            base["BestBidQty"] = depth[0]["BidQuantity"]
            base["BestAskQty"] = depth[0]["AskQuantity"]
        return base

    if response_code == 50 and len(packet) >= 10:
        base["DisconnectCode"] = struct.unpack_from("<h", packet, 8)[0]
        return base

    return base
