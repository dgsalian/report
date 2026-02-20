from __future__ import annotations

from ticklake.config.settings import Settings
from ticklake.core.models import Instrument, SubscriptionSet
from ticklake.ws.manager import build_connection_plans


def _instrument(instrument_id: int, instrument_type: str, option_type: str | None = None) -> Instrument:
    return Instrument(
        instrument_id=instrument_id,
        symbol=f"S{instrument_id}",
        trading_symbol=f"S{instrument_id}",
        underlying="ABC",
        exchange_segment="NSE",
        instrument_type=instrument_type,
        option_type=option_type,
    )


def test_build_connection_plans_topology() -> None:
    settings = Settings(WS_MAX_CONNECTIONS=5, WS_MKT_CONNECTIONS=1)
    subscription = SubscriptionSet(
        spot=[_instrument(1, "SPOT"), _instrument(2, "SPOT")],
        futures=[_instrument(3, "FUT")],
        options_ce=[_instrument(10, "OPT", "CE"), _instrument(11, "OPT", "CE")],
        options_pe=[_instrument(12, "OPT", "PE"), _instrument(13, "OPT", "PE")],
    )
    plans = build_connection_plans(subscription, settings)
    assert plans[0].connection_id == "mkt-0"
    assert len(plans[0].instruments) == 3
    option_plans = plans[1:]
    assert len(option_plans) == 1
    option_total = sum(len(plan.instruments) for plan in option_plans)
    assert option_total == 4
