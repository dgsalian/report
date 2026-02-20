from __future__ import annotations

from collections import defaultdict
from datetime import date
from decimal import Decimal
from statistics import median
from typing import Iterable

from ticklake.core.models import Instrument


def _nearest_expiry(expiries: set[date], as_of: date) -> date | None:
    future = sorted([expiry for expiry in expiries if expiry >= as_of])
    if future:
        return future[0]
    return sorted(expiries)[-1] if expiries else None


def _find_atm_strike(strikes: list[Decimal], spot_price: Decimal | None) -> Decimal | None:
    if not strikes:
        return None
    ordered = sorted(strikes)
    if spot_price is None:
        return Decimal(str(median([float(item) for item in ordered])))
    return min(ordered, key=lambda strike: abs(strike - spot_price))


def select_atm_options(
    options: Iterable[Instrument],
    spot_prices: dict[str, Decimal],
    window: int,
    as_of: date | None = None,
) -> list[Instrument]:
    as_of = as_of or date.today()

    by_underlying: dict[str, list[Instrument]] = defaultdict(list)
    for option in options:
        if option.expiry and option.strike is not None and option.option_type in {"CE", "PE"}:
            by_underlying[option.underlying].append(option)

    selected: list[Instrument] = []
    for underlying, items in by_underlying.items():
        expiries = {item.expiry for item in items if item.expiry is not None}
        expiry = _nearest_expiry(expiries, as_of)
        if expiry is None:
            continue

        filtered = [item for item in items if item.expiry == expiry]
        strikes = sorted({item.strike for item in filtered if item.strike is not None})
        spot_price = spot_prices.get(underlying)
        atm = _find_atm_strike(strikes, spot_price)
        if atm is None:
            continue

        if atm not in strikes:
            closest = min(strikes, key=lambda strike: abs(strike - atm))
            atm = closest
        atm_idx = strikes.index(atm)
        start = max(0, atm_idx - window)
        stop = min(len(strikes), atm_idx + window + 1)
        strike_slice = set(strikes[start:stop])

        for item in filtered:
            if item.strike in strike_slice:
                selected.append(item)

    return selected
