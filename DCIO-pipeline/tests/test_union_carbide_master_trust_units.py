"""(2026-12-12) Union Carbide 2025: "MFO DOW ... UNIT n" lines under "Value of Interest in
Master Trusts" are Dow Retirement Group Trust units (CIT table rows), never alternatives."""
import re
import src.schedule_4i_text_parser as sp


def _type(name):
    rt = sp.PLAN_PARSERS["131421730-001"]["row_asset_types"]
    return next((label for p, label in rt if re.search(p, name, re.I)), "")


def test_master_trust_units_typed_cit():
    assert _type("MFO DOW CHEM ABSOLUTE RETURN UNIT 12") == "Common/Collective Trust Fund"
    assert _type("MFO DOW CHEMICAL REAL ESTATE CORE OE FUNDS UNIT 16") == "Common/Collective Trust Fund"
    assert _type("MFO DOW UNIT 14") == "Common/Collective Trust Fund"


def test_partnerships_untouched():
    assert _type("MB SPECIAL OPPORTUNITIES FUND II (CAYMAN), LTD") == ""
    assert _type("STRATFORD LAND FUND III") == ""
