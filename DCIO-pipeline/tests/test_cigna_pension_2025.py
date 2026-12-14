"""(2026-12-14) Cigna Pension Plan 2025 (061059331-006), cusip_type_blocks:
new column header, "SAPELDI Total" rollup, and plan-only CIT retypes for the SSGA
non-lending index fund and JPMCB SSPF (user: CITs always in the CIT table)."""
import re
import src.schedule_4i_text_parser as sp

OPTS = sp.PLAN_PARSERS["061059331-006"]


def _retype(desc):
    return next((t for p, t in OPTS["row_asset_types"] if re.search(p, desc, re.I)), None)


def test_headers_and_totals():
    assert sp._CTB_COLUMNS_RE.search("Identity Cusip# Description Cost Current")
    assert sp._CTB_COLUMNS_RE.search("of Party Cusip# Description Cost Value")
    assert sp._CTB_TOTAL_RE.match("SAPELDI Total Cigna Pension Intermediate Liabilty Directed Investment (SAPELDI) 3,901,311 3,681,325")
    assert sp._CTB_TOTAL_RE.match("Total Cigna Real Estate Holdings Fund (SAPELDI) 209,299 209,656")
    assert not sp._CTB_TOTAL_RE.match("SAPELDI WINDJAMMER SENIOR EQUITY FUND 16,440 16,440")


def test_plan_only_cit_retypes():
    assert _retype("INTERMED U.S. CREDIT INDX NL F") == "Common/Collective Trust Fund"
    assert _retype("JP MORGAN SSPF") == "Common/Collective Trust Fund"
    for d in ("CLARION LION INDUSTRIAL TRUST", "BLACKSTONE PROPERTY PRTNRS LP", "PRISA III LP",
              "STRATEGIC PARTNERS FUND IX, L.", "FEDERATED GOVERNMENT OBL-PRM"):
        assert _retype(d) is None, d
