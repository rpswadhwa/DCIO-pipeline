"""(2026-12-15) NewMarket Corporation Master Trust 2025 (usbank_asset_detail): U.S. Bank
ASSET DETAIL rows "<name> <shares> <market> <book> <gain> <accrual> <yield>"; headings typed
plan-only; Total Assets is the grand total."""
import re
import src.schedule_4i_text_parser as sp

PID = "200812170-003"
OPTS = sp.PLAN_PARSERS[PID]


def test_row_and_grand():
    m = sp._UAD_ROW_RE.match("Fidelity Total Market Index Fund 700,000.123 116,622,145.07 90,000,000.00 "
                             "26,622,145.07 .00 1.23")
    assert m and m.group(1) == "Fidelity Total Market Index Fund" and m.group(3) == "116,622,145.07"
    assert not sp._UAD_ROW_RE.match("Total Mutual Funds-Equity 1.000 2.00 3.00 4.00 5.00 1.0")
    g = sp._UAD_GRAND_RE.search("Total Assets 1,234.567 868,148,980.35 700,000,000.00 1.00 2.00 1.1")
    assert g and g.group(1) == "868,148,980.35"
    assert sp._UAD_CUSIP_RE.match("315911693 Asset Minor Code 12").group(1) == "315911693"


def test_section_types_plan_only():
    def typ(h):
        return next((t for p, t in OPTS["section_asset_types"] if re.search(p, h)), "")
    assert OPTS["layout"] == "usbank_asset_detail"
    assert typ("Money Markets") == "Money Market Fund"  # MMF never MF
    assert typ("Mutual Funds-Equity") == "Mutual Fund"
    assert typ("Mutual Funds-Fixed Income") == "Mutual Fund"
    assert typ("Foreign Stocks") == "Common Stock"
    assert typ("Partnerships/Joint Ventures") == "Partnership Interest"
    assert typ("Some New Heading") == ""  # unknown heading -> parser returns None, never blank type
    assert re.match(OPTS["group_headings"], "Mutual Funds")
