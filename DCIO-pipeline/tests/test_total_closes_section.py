"""(2026-12-03) Text path: a "Total <plan-specific section name>" line closes the section, so the
next, unrecognised section ("* Investments measured at net asset value:") does not inherit the
closed section's type. SUNY RF 2025 VEBA p20: NAV-measured LPs were typed Mutual Fund and
never reached the alternatives table."""
from contextlib import contextmanager
import src.text_extract as te

PAGE = """SCHEDULE H, LINE 4i - SCHEDULE OF ASSETS (HELD AT END OF YEAR)
(a) Identity of Issue Description of Investment Cost Current Value
* Money market fund:
Dreyfus Dreyfus Money Market Fund $ 9,122,305 $ 9,122,305
Total money market fund 9,122,305 9,122,305
* Mutual funds and exchange traded funds:
Ishares Ishares US Treasury Bond ETF 8,823,455 8,876,828
Vanguard Vanguard S&P 500 ETF 3,757,183 4,535,404
Total mutual and exchange traded funds 12,580,638 13,412,232
* Investments measured at net asset value:
Partners Capital Condor Fund XII Partners Capital Condor Fund XII 5,329,340 5,547,572
Blackstone Property Partners LP Blackstone Property Partners LP 8,031,895 6,120,971
Total investments measured at net asset value 13,361,235 11,668,543
"""


class _Page:
    def __init__(self, text):
        self._t, self.chars = text, []

    def extract_text(self, *a, **k):
        return self._t

    def extract_words(self, *a, **k):
        return []

    def extract_tables(self, *a, **k):
        return []

    def find_tables(self, *a, **k):
        return []

    width, height = 612, 792


def _rows(monkeypatch, text):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page(text)]})()
    monkeypatch.setattr(te.pdfplumber, "open", fake_open)
    return te.extract_text_based_investments("x/ACK.pdf", 1)


def test_total_section_close_label():
    f = te._is_total_section_close
    assert f("Total mutual and exchange traded funds 49,075,003")
    assert f("Total investments measured at net asset value 196,921,695")
    # Fund names that start with "Total" use the singular and must stay holdings.
    assert not f("Total Return Fund")
    assert not f("Total Stock Market Index Fund Admiral 1,234")
    assert not f("Vanguard Total Bond Market Index")


def test_nav_section_not_typed_as_previous_section(monkeypatch):
    rows = _rows(monkeypatch, PAGE)
    types = {r["current_value"]: r["asset_type"] for r in rows}
    assert types["4535404"] == "Mutual Fund"
    assert types["8876828"] == "Mutual Fund"
    # NAV-section rows: type unknown here (left blank for later rules), never Mutual Fund.
    assert types["5547572"] != "Mutual Fund"
    assert types["6120971"] != "Mutual Fund"
    # Section totals are not holdings.
    assert "13412232" not in types
    assert "11668543" not in types


ELEVATOR = """SCHEDULE H TO FORM 5500, LINE 4i - SCHEDULE OF ASSETS (HELD AT END OF YEAR)
(b) IDENTITY OF ISSUE (c) DESCRIPTION OF INVESTMENT (d) COST (e) CURRENT VALUE
COMMON /COLLECTIVE TRUSTS:
BNYM MELLON CF SL AGGREGATE BOND INDEX FUND 889,112 93,786,994 94,079,772
SCHRODER DIVERSIFIED GROWTH PORTFOLIO LP 119,454,985 85,000,000 119,454,985
TOTAL COMMON/COLLECTIVE TRUSTS 178,786,994 213,534,757
LIMITED PARTNERSHIPS:
BLUE OCEAN ONSHORE FUND LP 44,112,578 94,566,858
SENTINEL REAL ESTATE FUND LP 50,000,000 45,919,124
"""


def test_limited_partnerships_heading_after_cit_total(monkeypatch):
    """National Elevator Health Benefit Plan 2025 p75: LPs under "LIMITED PARTNERSHIPS:" were typed CIT."""
    types = {r["current_value"]: r["asset_type"] for r in _rows(monkeypatch, ELEVATOR)}
    assert types["94079772"] == "Common/Collective Trust Fund"
    assert types["94566858"] == "Partnership Interest"
    assert types["45919124"] == "Partnership Interest"


AMEREN = """SCHEDULE H, Line 4i - SCHEDULE OF ASSETS (HELD AT END OF YEAR)
Identity of issue, borrower, Description of investment including maturity date, Current
lessor, or similar party rate of interest, collateral, par, or maturity value Cost value
PARTNERSHIP/JOINT VENTURE INTERESTS
GQG PARTNERS LLC 121,385,769.0000SHARES GQG PARTNERS GLOBAL EQUITY FUND 58,261,838.68 1 21,385,769.00
TOTAL PARTNERSHIP/JOINT VENTURE INTERESTS 5 8,261,838.68 121,385,769.00
COMMON/COLLECTIVE TRUST
* WELLINGTON MANAGEMENT COMPANY LLP 25,434,484.7080SHARES WELLINGTON CTF CORE BOND PLUS 3 01,211,978.82 2 71,894,641.53
"""


def test_split_leading_digit_after_decimal_cost(monkeypatch):
    """Ameren Retiree Welfare 2025 p35: "58,261,838.68 1 21,385,769.00" stored GQG at $21.4M, not $121.4M."""
    rows = _rows(monkeypatch, AMEREN)
    vals = {r["current_value"] for r in rows}
    assert "121385769.00" in vals
    assert "271894641.53" in vals
    assert "21385769.00" not in vals and "71894641.53" not in vals
    # The JV total line is a total, not a second holding.
    assert len([r for r in rows if r["current_value"] == "121385769.00"]) == 1
