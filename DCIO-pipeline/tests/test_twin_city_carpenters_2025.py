"""(2026-12-14) Twin City Carpenters and Joiners Pension Fund 2025 (416043137-001,
new layout units_mv_book_accrued). Line-level checks only (no PDF); the PDF run
was checked by hand: pp.25-71, 457 rows, trustworthy, every bucket ties to the
audited statements (CTF $922.54M, Mutual Funds $72.53M, 103-12 $89.60M)."""
import re
import src.schedule_4i_text_parser as sp

PID = "416043137-001"
OPTS = sp.PLAN_PARSERS[PID]


def _row_type(name):
    return next((t for p, t in OPTS["row_asset_types"] if re.search(p, name, re.I)), None)


def test_row_and_total_regexes():
    m = sp._UMBA_ROW_RE.match("1 SCHRODERINTERNATIONALALPHA 147,037,661.93 65,000,000.00 13,700,000.00 3")
    assert m and m.group("mv") == "147,037,661.93" and m.group("name") == "SCHRODERINTERNATIONALALPHA"
    m = sp._UMBA_ROW_RE.match("4,550,000 USTREASBOND2.875%05/15/2043 3,532,119.50 4,858,811.71 Aa1 16,351.56 1")
    assert m and m.group("mv") == "3,532,119.50"
    m = sp._UMBA_ROW_RE.match("1 NBCROSSROADSXXIVFUND24PLAN 23,404,724. 00 19,500,000.00 0.00 3")
    assert m and sp._umba_amount(m.group("mv")) == 23404724.0
    t = sp._UMBA_TOTAL_RE.match("TOTALLIMITEDPARTNERSHIPS 525,523,509.42 319,132,203.58 13,721,889.44")
    assert t and t.group("h") == "LIMITEDPARTNERSHIPS"
    assert sp._UMBA_ACCRUAL_RE.match("DIS WALTDISNEYCO 0.00 0.00 16,515.75 1")
    assert not sp._UMBA_ACCRUAL_RE.match("41,480 OMC OMNICOMGROUPINC 3,349,510.00 3,235,573.60 33,184.00 1")


def test_spaced_name():
    dense = "1 SCHRODERINTERNATIONAL ALPHA 147"
    spaced = "1 SCHRODER INTERNATIONAL ALPHA 1 4 7"
    assert sp._umba_spaced(dense, spaced, 2, 29) == "SCHRODER INTERNATIONAL ALPHA"


def test_retypes_match_statements_buckets():
    assert _row_type("AFL-CIO HOUSING INVESTMENT TRUST") == "Mutual Fund"
    assert _row_type("AFL-CIO BUILDING INVESTMENT TRUST FUND") == "Common/Collective Trust Fund"
    assert _row_type("MEPT PROPERTY TRUST") == "Common/Collective Trust Fund"
    assert _row_type("ZVAY SSGA MSCI ACWI EX USA IMI NL FUND ZVAY") == "Common/Collective Trust Fund"
    assert _row_type("BRIGADE CREDIT OFFSHORE FUND II LTD D-RU24") == "Hedge Fund"
    for n in ("MARATHON-LONDON INTL GROUP TRUST FUND", "SCHRODER INTERNATIONAL ALPHA FUND LP",
              "NB CROSSROADS FUNDS XXII", "INVESCO- UBC RUSSELL 3000 INDEX TRUST CL C FUND #306"):
        assert _row_type(n) is None, n


def test_plan_only():
    assert [p for p, o in sp.PLAN_PARSERS.items() if o.get("layout") == "units_mv_book_accrued"] == [PID]
    assert [p for p, o in sp.PLAN_PARSERS.items() if "misprints" in o] == [PID]
    assert OPTS["misprints"]["LIMITEDPARTNERSHIPS"] == (2371964.0, True)
