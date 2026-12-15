"""(2026-12-12) CNA Retirement Plan 2025 (typed_maturity_rate, closing_names):
its closing "TOTAL <name> $ <cost> $ <value>" prints no par, and the par /
maturity / rate / unit columns after each name are cut (name_tail)."""
import re
import src.schedule_4i_text_parser as sp

PID = "362114545-001"
OPTS = sp.PLAN_PARSERS[PID]


def test_options_plan_only():
    assert [p for p, o in sp.PLAN_PARSERS.items() if "closing_amounts" in o] == [PID]
    assert [p for p, o in sp.PLAN_PARSERS.items() if "name_tail" in o] == [PID]


def test_name_tail():
    cut = lambda s: re.sub(OPTS["name_tail"], "", s)
    assert cut("AbbVie Inc. 2,000,000 5/14/2045 4.70 Par") == "AbbVie Inc."
    assert cut("ACG HOLDINGS INC COM (RSTD) 20 N/A N/A Shares") == "ACG HOLDINGS INC COM (RSTD)"
    assert cut("GOLDENTREE STRUCTURED PRODUCTS OPPS 2013 N/A N/A N/A") == "GOLDENTREE STRUCTURED PRODUCTS OPPS 2013"
    assert cut("BBCMS Mortgage Trust 2017-C1 4,783,171 2/17/2050 1.04 Par") == "BBCMS Mortgage Trust 2017-C1"


def test_start_and_columns():
    assert re.match(OPTS["start_heading"], "CNA RETIREMENT PLAN", re.I)
    assert re.match(OPTS["columns_re"], "CUSIP Description Amount Maturity Rate Par/Shares Cost Current Value", re.I)


def test_unum_tail_wrap_plan_only():
    # (2026-12-12) Unum 2025's names run on after the amounts; no other plan.
    # Washington Gas 2025 added (2026-12-12). Kirkland & Ellis 2011 Retirement Plan added (2026-12-14).
    assert sorted(p for p, o in sp.PLAN_PARSERS.items() if o.get("tail_wrap")) == ["361326630-006", "530162882-001", "621598430-001"]
    assert sp.PLAN_PARSERS["621598430-001"].get("headings")


def test_soi_row_asset_types_plan_only():
    # (2026-12-12) PSEG's money-market pool printed under JV and Eaton's Pretium fund under
    # OTHER INVESTMENTS are retyped; no other soi plan.
    soi = [p for p, o in sp.PLAN_PARSERS.items() if o.get("layout") == "soi_revalued_cost" and "row_asset_types" in o]
    assert sorted(soi) == ["223393752-001", "256263994-047", "476268243-001"]  # PSEG; Eaton's Pretium SFR III (2026-12-12)
    (pat, label), = sp.PLAN_PARSERS["223393752-001"]["row_asset_types"]
    assert re.search(pat, "PSEG DB PRIME MONEY MARKET", re.I) and label == "Short-Term Investment Fund"


def test_visteon_stop_without_header_plan_only():
    # (2026-12-12) Visteon's one-page list has a bare grand total; the 4j pages follow.
    assert [p for p, o in sp.PLAN_PARSERS.items() if o.get("stop_without_header")] == ["383519512-003"]


def test_shares_value_cost_plan_only():
    # (2026-12-12) Aircond's "<shares> <name> <value> <cost>" layout: one plan, its sections typed.
    assert [p for p, o in sp.PLAN_PARSERS.items() if o.get("layout") == "shares_value_cost"] == ["956035386-001",
                                                                                     "956090541-001"]  # San Diego Laborers (2026-12-14)
    assert sp._svc_join("2 ,258,708 Fund A $ 3 ,078,984 $ ( 29)") == "2,258,708 Fund A $ 3,078,984 $ (29)"
    m = sp._SVC_SECTION_RE.match("Shares Partnerships (Continued) Value Cost")
    assert m.group(1) == "Partnerships" and m.group(2)
