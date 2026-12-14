"""(2026-12-14) Pipe Fitters' Retirement Fund, Local 597 2025: summary_statement
layout - p.27 Investment Summary rows plus the custodial statement's Detailed
Holdings for its "Attached" lines; scoped to plan 626105084-001 only."""
import re
import src.schedule_4i_text_parser as sp

OPTS = sp.PLAN_PARSERS["626105084-001"]


def test_registry_entry():
    assert OPTS["layout"] == "summary_statement"
    assert re.search(OPTS["start_heading"], "Pipe Fitters' Retirement Fund, Local 597", re.I | re.M)
    assert [p for p, o in sp.PLAN_PARSERS.items() if o.get("layout") == "summary_statement"] == ["626105084-001"]


def test_statement_item_line():
    m = sp._SS_ITEM_RE.match("GOLDMAN SACHS FINANCIAL SQUARE- PRINCIPA 6,700,580.1600 1.00 "
                             "6,700,580.16 6,700,580.16 0.00 30,330.73")
    assert m and m.group(1) == "GOLDMAN SACHS FINANCIAL SQUARE- PRINCIPA" and m.group(4) == "6,700,580.16"
    t = sp._SS_DETAIL_TOTAL_RE.match("Total Market Value 967,317,691.93 944,000,000.00 1.00 2.00")
    assert t and t.group(1) == "Market Value"


def test_detail_section_types():
    def typ(h):
        return next((l for p, l in sp._SS_DETAIL_TYPES if re.search(p, h, re.I)), None)
    assert typ("Mutual Funds Taxable") == "Mutual Fund"
    assert typ("C I F - Fixed Income") == "Common/Collective Trust Fund"
    assert typ("Closely Held - Equity") == "Common/Collective Trust Fund"
    assert typ("Corporate Bonds") == "Bond"
    assert typ("Debt Securities") is None
