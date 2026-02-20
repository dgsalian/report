from __future__ import annotations

from datetime import date

from ticklake.universe.master_loader import build_subscription_set, load_instruments


def test_load_instruments_supports_alt_headers_and_nse_only(tmp_path) -> None:
    master = tmp_path / "master.csv"
    master.write_text(
        "\n".join(
            [
                "EXCH_ID,SEGMENT,SECURITY_ID,INSTRUMENT,UNDERLYING_SYMBOL,SYMBOL_NAME,DISPLAY_NAME,SM_EXPIRY_DATE,STRIKE_PRICE,OPTION_TYPE,LOT_SIZE",
                "BSE,E,1,EQUITY,ABC,ABC,ABC EQ,,,XX,1",
                "NSE,E,2,EQUITY,NIFTY,NIFTY,NIFTY EQ,,,XX,1",
                "NSE,D,3,OPTIDX,NIFTY,NIFTY-27MAR2026-22000-CE,NIFTY CE,27-03-2026 14:30,22000,CE,50",
                "NSE,D,4,OPTIDX,NIFTY,NIFTY-27MAR2026-22000-PE,NIFTY PE,27-03-2026 14:30,22000,PE,50",
                "NSE,D,5,OPTFUT,NIFTY,NIFTY-27MAR2026-22000-XX,NIFTY X,27-03-2026 14:30,22000,XX,50",
                "NSE,C,6,FUTCUR,USDINR,USDINR-27MAR2026-FUT,USDINR FUT,27-03-2026 14:30,0,XX,1",
            ]
        ),
        encoding="utf-8",
    )

    instruments = load_instruments(master, exchange="NSE")
    assert [item.instrument_id for item in instruments] == [2, 3, 4, 5, 6]
    assert instruments[3].instrument_type == "OPT"
    assert instruments[1].expiry == date(2026, 3, 27)
    assert instruments[0].exchange_segment == "NSE_EQ"
    assert instruments[1].exchange_segment == "NSE_FNO"
    assert instruments[4].exchange_segment == "NSE_CURRENCY"

    subscriptions = build_subscription_set(instruments, option_strike_window=1, as_of=date(2026, 2, 19))
    assert len(subscriptions.spot) == 1
    assert len(subscriptions.options_ce) == 1
    assert len(subscriptions.options_pe) == 1


def test_load_instruments_supports_mcx_filter(tmp_path) -> None:
    master = tmp_path / "master.csv"
    master.write_text(
        "\n".join(
            [
                "EXCH_ID,SEGMENT,SECURITY_ID,INSTRUMENT,UNDERLYING_SYMBOL,SYMBOL_NAME,DISPLAY_NAME,SM_EXPIRY_DATE,STRIKE_PRICE,OPTION_TYPE,LOT_SIZE",
                "NSE,D,100,FUTIDX,NIFTY,NIFTY-27MAR2026-FUT,NIFTY FUT,27-03-2026 14:30,0,XX,50",
                "MCX,D,200,FUTCOM,CRUDEOIL,CRUDEOIL-19MAR2026-FUT,CRUDE FUT,19-03-2026 14:30,0,XX,100",
            ]
        ),
        encoding="utf-8",
    )

    instruments = load_instruments(master, exchange="MCX")
    assert [item.instrument_id for item in instruments] == [200]
    assert instruments[0].exchange_segment == "MCX_COMM"
    assert instruments[0].instrument_type == "FUT"
