"""(2026-12-12) Roche Master Trust and Jones Day DB Master Trust 2025 (flat_cost_value):
plan-only options (nil_cost, row_id, grand_value, value_tolerance, cost_tolerance) and
PDF-checked typing rules."""
import re
import src.schedule_4i_text_parser as sp

ROCHE, JD = "901131832-002", "346556769-007"


def _first(pid, desc):
    return next((l for p, l in sp.PLAN_PARSERS[pid]["row_asset_types"] if re.search(p, desc, re.I)), "")


def test_new_options_plan_only():
    for key, pids in {"nil_cost": {ROCHE}, "row_id": {JD}, "grand_value": {JD},
                      "value_tolerance": {JD}}.items():
        assert {pid for pid, o in sp.PLAN_PARSERS.items()
                if key in o and o.get("layout") == "flat_cost_value"} == pids, key


def test_no_backspace_in_patterns():
    for pid in (ROCHE, JD):
        o = sp.PLAN_PARSERS[pid]
        for p, _ in o["row_asset_types"]:
            assert "\x08" not in p
        assert "\x08" not in o["start_heading"]


def test_jones_day_typing():
    assert _first(JD, "MFO VANGUARD SCOTTSDALE FDS LONG-TERM TREAS INDEX FD INSTL SHS") == "Mutual Fund"
    assert _first(JD, "MFO VANGUARD FIDUCIARY TR CO 500 INDEX TR") == "Common/Collective Trust Fund"
    assert _first(JD, "CF ELLIOTT INTERNATIONAL LTD") == "Hedge Fund"
    assert _first(JD, "US TREASURY N/B 4.25% DUE 05-15-2035") == "Bond"
    assert _first(JD, "CARLYLE REALTY PARTNERS IX") == "Real Estate"
    assert _first(JD, "AMERICAN SECURITIES PARTNERS IX LP") == ""  # untyped -> Partnership Interest
    assert re.match(sp.PLAN_PARSERS[JD]["row_id"], "912810TM0 US TREASURY").group(1) == "912810TM0"
    assert re.match(sp.PLAN_PARSERS[JD]["grand_value"], "Per Above 1,309,024,640").group(1) == "1,309,024,640"


def test_roche_typing():
    assert _first(ROCHE, "UBS TRUMBULL PROPERTY FUND") == "Real Estate"
    assert _first(ROCHE, "FIDELITY GROUP TR FOR EMPLOYEE BENEFIT PLANS") == "Common/Collective Trust Fund"
    assert _first(ROCHE, "ACME CORP SR SECURED 144A") == "Bond"
