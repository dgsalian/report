from __future__ import annotations

import csv
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterable

from ticklake.core.models import Instrument, SubscriptionSet
from ticklake.universe.atm_resolver import select_atm_options


def _normalize_row(raw: dict[str, str]) -> dict[str, str]:
    normalized: dict[str, str] = {}
    for key, value in raw.items():
        if key is None:
            continue
        normalized[str(key).strip().lower()] = "" if value is None else str(value).strip()
    return normalized


def _pick(row: dict[str, str], *keys: str) -> str:
    for key in keys:
        value = row.get(key.lower(), "")
        if value not in ("", None):
            return value
    return ""


def _parse_date(value: str) -> date | None:
    if not value:
        return None
    for fmt in (
        "%Y-%m-%d",
        "%d-%m-%Y",
        "%d-%b-%Y",
        "%Y/%m/%d",
        "%d-%m-%Y %H:%M",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d %H:%M:%S",
    ):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    return None


def _parse_decimal(value: str) -> Decimal | None:
    if not value:
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _parse_int(value: str) -> int | None:
    if not value:
        return None
    try:
        return int(float(value))
    except ValueError:
        return None


def _normalize_instrument_type(raw: str, option_type: str | None) -> str:
    text = (raw or "").upper()
    if "OPT" in text or option_type in {"CE", "PE"}:
        return "OPT"
    if "FUT" in text:
        return "FUT"
    return "SPOT"


def _map_exchange_segment(exchange: str, segment: str, instrument_name: str) -> str | None:
    ex = (exchange or "").upper()
    seg = (segment or "").upper()
    inst = (instrument_name or "").upper()

    if ex == "NSE":
        if seg == "D":
            return "NSE_FNO"
        if seg == "C":
            return "NSE_CURRENCY"
        if seg == "E":
            return "NSE_EQ"
        if seg == "I" or "INDEX" in inst:
            return "IDX_I"
        return "NSE_EQ"
    if ex == "BSE":
        if seg == "D":
            return "BSE_FNO"
        if seg == "C":
            return "BSE_CURRENCY"
        if seg == "E":
            return "BSE_EQ"
    if ex == "MCX":
        return "MCX_COMM"
    return None


def load_instruments(master_path: Path, exchange: str = "NSE") -> list[Instrument]:
    if not master_path.exists():
        raise FileNotFoundError(f"Instrument master not found: {master_path}")

    target_exchange = (exchange or "NSE").upper()
    instruments: list[Instrument] = []
    with master_path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for raw_row in reader:
            row = _normalize_row(raw_row)
            instrument_id = _parse_int(
                _pick(
                    row,
                    "SEM_SMST_SECURITY_ID",
                    "SECURITY_ID",
                    "security_id",
                    "SecurityId",
                    "instrument_id",
                    "token",
                )
            )
            if not instrument_id:
                continue
            symbol = _pick(
                row,
                "SEM_TRADING_SYMBOL",
                "SYMBOL_NAME",
                "SM_SYMBOL_NAME",
                "symbol",
                "trading_symbol",
            )
            trading_symbol = (
                _pick(row, "SEM_CUSTOM_SYMBOL", "DISPLAY_NAME", "custom_symbol", "display_symbol") or symbol
            )
            underlying = (
                _pick(
                    row,
                    "SEM_UNDERLYING_SYMBOL",
                    "UNDERLYING_SYMBOL",
                    "SM_SYMBOL_NAME",
                    "underlying",
                    "underlying_symbol",
                )
                or symbol
            )
            option_type = _pick(row, "SEM_OPTION_TYPE", "option_type").upper() or None
            expiry = _parse_date(_pick(row, "SEM_EXPIRY_DATE", "SM_EXPIRY_DATE", "expiry", "expiry_date"))
            strike = _parse_decimal(_pick(row, "SEM_STRIKE_PRICE", "strike", "strike_price"))
            lot_size = _parse_int(_pick(row, "SEM_LOT_UNITS", "LOT_SIZE", "lot_size", "lotsize"))
            instrument_name = _pick(
                row,
                "SEM_INSTRUMENT_NAME",
                "INSTRUMENT",
                "INSTRUMENT_TYPE",
                "SEM_EXCH_INSTRUMENT_TYPE",
                "instrument_type",
                "series",
            )
            row_exchange = (_pick(row, "SEM_EXM_EXCH_ID", "EXCH_ID", "exchange_segment", "exchange") or "NSE").upper()
            if row_exchange != target_exchange:
                continue
            segment = _pick(row, "SEM_SEGMENT", "SEGMENT", "segment")
            exchange_segment = _map_exchange_segment(row_exchange, segment, instrument_name)
            if exchange_segment is None:
                continue

            instruments.append(
                Instrument(
                    instrument_id=instrument_id,
                    symbol=symbol,
                    trading_symbol=trading_symbol,
                    underlying=underlying,
                    exchange_segment=exchange_segment,
                    instrument_type=_normalize_instrument_type(instrument_name, option_type),
                    option_type=option_type if option_type in {"CE", "PE"} else None,
                    strike=strike,
                    expiry=expiry,
                    lot_size=lot_size,
                )
            )
    return instruments


def classify_instruments(instruments: Iterable[Instrument]) -> dict[str, list[Instrument]]:
    grouped: dict[str, list[Instrument]] = defaultdict(list)
    for instrument in instruments:
        grouped[instrument.instrument_type].append(instrument)
    return grouped


def build_subscription_set(
    instruments: Iterable[Instrument],
    option_strike_window: int,
    spot_prices: dict[str, Decimal] | None = None,
    as_of: date | None = None,
) -> SubscriptionSet:
    as_of = as_of or date.today()
    grouped = classify_instruments(instruments)
    spot_all = grouped.get("SPOT", [])
    futures_all = grouped.get("FUT", [])
    options_all = grouped.get("OPT", [])

    # Keep futures only for active expiries and cap to near contracts per underlying.
    futures_active = [item for item in futures_all if item.expiry is not None and item.expiry >= as_of]
    futures_by_underlying: dict[str, list[Instrument]] = defaultdict(list)
    for item in futures_active:
        futures_by_underlying[item.underlying].append(item)
    futures: list[Instrument] = []
    for _, items in futures_by_underlying.items():
        expiries = sorted({item.expiry for item in items if item.expiry is not None})
        for expiry in expiries[:3]:
            futures.extend([item for item in items if item.expiry == expiry])

    # Restrict options to active contracts and derive spot universe from derivative underlyings.
    options_active = [
        item
        for item in options_all
        if item.expiry is not None and item.expiry >= as_of and item.option_type in {"CE", "PE"}
    ]
    derivative_underlyings = {item.underlying for item in [*futures, *options_active]}
    spot = [item for item in spot_all if item.underlying in derivative_underlyings]
    spot_universe = {item.underlying for item in spot}
    options_filtered = [item for item in options_active if item.underlying in spot_universe]

    selected = select_atm_options(
        options=options_filtered,
        spot_prices=spot_prices or {},
        window=option_strike_window,
        as_of=as_of,
    )
    options_ce = [o for o in selected if o.option_type == "CE"]
    options_pe = [o for o in selected if o.option_type == "PE"]
    return SubscriptionSet(spot=spot, futures=futures, options_ce=options_ce, options_pe=options_pe)
