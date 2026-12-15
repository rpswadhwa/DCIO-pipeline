"""(2026-12-14) LIUNA Staff and Affiliates Pension Fund 2025 (typed_maturity_rate,
LIUNA National's layout): its limited partnerships and other investments
section ($748,824,950 = cert JV) holds two collective trusts, a forward
currency line and a hedge fund; the rest are partnerships."""
import re
import src.schedule_4i_text_parser as sp

PID = "520743575-001"
OPTS = sp.PLAN_PARSERS[PID]


def row_type(line):
    return next((t for p, t in OPTS["row_asset_types"] if re.search(p, line, re.I)), "")


def test_skip_lines():
    skip = re.compile(OPTS["skip_lines"])
    assert skip.search("Investment Management - J. P. Morgan")
    assert skip.search("Investment Manager - Ryan Labs Asset Management")
    assert skip.search("Janus Capital Management, LLC")
    assert skip.search("Working Account")
    assert not skip.search("JANUS HENDERSON GROUP PLC N/A N/A N/A 100 1,000 1,200")


def test_lp_section_rows():
    assert row_type("GLOBEFLEX INT'L ALL CAP COMMINGLED TRUST N/A N/A N/A N/A 20,378,583 46,939,148") \
        == "Common/Collective Trust Fund"
    assert row_type("RCTS EMERGING MARKETS EQUITY N/A N/A N/A N/A 88,879,200 170,061,773") \
        == "Common/Collective Trust Fund"
    assert row_type("FORWARD CURRENCY DERIVATIVES N/A N/A N/A N/A 6,716,184 6,716,184") == "Derivative"
    assert row_type("ENTRUST CAPITAL DIVERSIFIED FUND QP LTD N/A N/A N/A N/A 1,049,363 71,657") == "Hedge Fund"
    assert row_type("POMONA CAPITAL X N/A N/A N/A N/A 18,945,613 23,855,658") == "Partnership Interest"
    # The pooled fund prints shares: not a partnership.
    assert row_type("UBS CANADIAN BOND FUND SERIES A N/A N/A N/A 355,963 1,883,601 1,671,093") == ""


def test_lp_heading_untyped_plan_only():
    (pat, label), = OPTS["heading_asset_types"]
    assert label == "" and re.search(pat, "Limited partnerships and other investments", re.I)
    assert sp.PLAN_PARSERS["526074345-001"].get("heading_asset_types") is None
