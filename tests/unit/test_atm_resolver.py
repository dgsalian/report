from __future__ import annotations

from datetime import date
from decimal import Decimal

from ticklake.core.models import Instrument
from ticklake.universe.atm_resolver import select_atm_options


def _opt(strike: int, option_type: str) -> Instrument:
    return Instrument(
        instrument_id=100000 + strike + (1 if option_type == "CE" else 2),
        symbol=f"ABC{strike}{option_type}",
        trading_symbol=f"ABC{strike}{option_type}",
        underlying="ABC",
        exchange_segment="NSE",
        instrument_type="OPT",
        option_type=option_type,
        strike=Decimal(strike),
        expiry=date(2026, 2, 26),
        lot_size=1,
    )


def test_select_atm_options_window() -> None:
    options = []
    for strike in [90, 95, 100, 105, 110, 115]:
        options.append(_opt(strike, "CE"))
        options.append(_opt(strike, "PE"))

    selected = select_atm_options(
        options=options,
        spot_prices={"ABC": Decimal("103")},
        window=1,
        as_of=date(2026, 2, 20),
    )
    selected_strikes = sorted({int(item.strike) for item in selected if item.strike is not None})
    assert selected_strikes == [100, 105, 110]
    assert sum(1 for item in selected if item.option_type == "CE") == 3
    assert sum(1 for item in selected if item.option_type == "PE") == 3
