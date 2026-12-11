"""Boeing 2025 flat_cost_value registry instructions (2026-12-10)."""
import re

from src.schedule_4i_text_parser import PLAN_PARSERS, _FCV_ASSET_TYPES, _FCV_TOTAL_RE

BOEING = PLAN_PARSERS["910425694-062"]


def _type(name):
    return next((t for p, t in list(BOEING["row_asset_types"]) + _FCV_ASSET_TYPES if re.search(p, name)), "")


def test_total_line_found():
    assert _FCV_TOTAL_RE.match("TOTAL MASTER TRUST INVESTMENTS $ 38,077,029,035 $ 4 5,323,636,889")


def test_boeing_row_types():
    assert _type("PLAINS ALL AMERICAN PIPELINE LP / PAA FINANCE CORP") == "Bond"
    assert _type("GLP CAPITAL LP / GLP FINANCING II INC CALLABLE") == "Bond"
    assert _type("TAIWAN SEMICONDUCTOR MANUFACTURING CO LTD COMMON") == "Common Stock"
    assert _type("JPMCB LIQUIDITY") == "Short-Term Investment Fund"
    assert _type("CAPITAL GUARDIAN INTERNATIONAL EQUITY FUND UNIT") == "Common/Collective Trust Fund"
    assert _type("DAVIDSON KEMPNER DISTRESSED OPPORTUNITIES") == "Hedge Fund"
    # Private funds still type through the layout's own list.
    assert _type("THOMA BRAVO FUND XIII, L.P.") == "Partnership Interest"
    assert _type("ELLIOTT INTERNATIONAL LIMITED") == "Hedge Fund"
    assert BOEING["cost_tolerance"] == 500.0
