"""(2026-12-15) Colgate-Palmolive Savings & Investment Plans Master Trust 2025
(bny_cusip_detail, plan-only): BNY "INVESTMENT DETAIL W/ CUSIP" rows, typed by plan rules."""
import re
import src.schedule_4i_text_parser as sp

PID = "263205775-102"
OPTS = sp.PLAN_PARSERS[PID]


def _type(first_line, section):
    hit = next((t for p, t in OPTS["row_asset_types"] if re.search(p, first_line)), "")
    return hit or next((t for p, t in OPTS["section_asset_types"] if re.search(p, section)), "")


def test_plan_only_layout():
    assert OPTS["layout"] == "bny_cusip_detail"
    assert [k for k, v in sp.PLAN_PARSERS.items() if v.get("layout") == "bny_cusip_detail"] == [PID]


def test_row_and_totals_regex():
    m = sp._BCD_ROW_RE.match("2,339,781.6350 AMERICAN FD EURO PAC 125,464,388.42 60.5800 141,743,971.45 16,279,583.03")
    assert m.group(2) == "AMERICAN FD EURO PAC" and m.group(5) == "141,743,971.45"
    assert sp._BCD_ROW_RE.match("6,886.0000 T ROWE LG CAP US PL 1,634,733.63 228.9200 1,576,343.12 58,390.51-")
    assert sp._BCD_MULTI_TOTAL_RE.match("9,820,826.7700 9,820,826.77 9,820,826.77 0.00")
    assert sp._BCD_GRAND_RE.search("TOTAL INVESTMENT 2,213,817,888.23 2,750,597,259.76 536,779,371.53")
    assert not sp._BCD_GRAND_RE.search("TOTAL INVESTMENTS EQUITY 1,910,298,665.57 2,451,952,231.67 541,653,566.10")


def test_types():
    assert _type("EUPAC FUND-R-6", "EQUITY") == "Mutual Fund"
    assert _type("NEUBERGER GENESIS FUND-R6", "EQUITY") == "Mutual Fund"
    assert _type("BAIRD CORE PLUS BOND-INST", "FIXED INCOME SECURITIES") == "Mutual Fund"
    assert _type("DREYFUS GOVT CAS MGMT INST 289", "CASH EQUIVALENTS") == "Money Market Fund"
    for cit in ("SSGA S&P 500 INDEX", "LIFEPATH INDEX 2040 FUND F", "BLACKROCK INSTL TR CO N A INVT",
                "WTRISC DIAMOND HILL LC CO-R2", "EB TEMP INV FD"):
        assert _type(cit, "EQUITY") == "Common/Collective Trust Fund", cit
    assert _type("VOYA 14678 IN", "FIXED INCOME SECURITIES") == "Stable Value Fund"
    assert _type("COLGATE-PALMOLIVE CO", "EQUITY") == "Employer Stock"
    assert _type("APPLE INC", "EQUITY") == "Common Stock"
