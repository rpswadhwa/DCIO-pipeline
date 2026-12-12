"""(2026-12-12) DGA Producer (typed_maturity_rate) 2025 header ends in "Rate (%) Value";
Parker DB Pension (soi_revalued_cost) is BNY's M1102E report in a cid-shifted font."""
import re
import src.schedule_4i_text_parser as sp


def test_dga_columns_re_plan_scoped():
    o = sp.PLAN_PARSERS["956027308-002"]
    assert o["layout"] == "typed_maturity_rate"
    assert re.match(o["columns_re"], "Rate (%) Value", re.I)
    assert not re.match(o["columns_re"], "Rate (%) Value Other", re.I)


def test_parker_registered_soi():
    o = sp.PLAN_PARSERS["340451060-080"]
    assert o["layout"] == "soi_revalued_cost"
    assert re.match(o["start_heading"], "INTEREST-BEARING CASH")
