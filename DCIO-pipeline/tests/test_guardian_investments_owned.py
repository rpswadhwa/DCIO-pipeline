"""(2026-12-12) The Guardian Master Pension Plan Trust 2025 (investments_owned_sections):
a trustee holdings list with no totals; every line must parse, split digits rejoin."""
import pdfplumber
import src.schedule_4i_text_parser as sp

PID = "135123390-020"
HEAD = "The Guardian Life Insurance Trust\nInvestments Owned as of 12/31/2025\n"
P1 = HEAD + """Bonds
CUSIP Description Interest Maturity Amortized Cost MarketValue
00287YCB3 ABBVIE INC 4.25% Due 11/21/2049 MN21 4.2511/21/2049 5,629,861 4,132,917
03040WAJ4 AMERICAN WATER CAP CORP 4.3% Due 12/1/2042 JD1 4.312/01/2042 499,345 4 36,586
"""
P2 = HEAD + """Mutual Funds
CUSIP Description Shares Acquisition Cost Market Value Market Price
922040209 VANGUARD INST INDEX FUND 7,023.69 2,309,808 3,877,569 5 52.07
922908819 VANGUARD SMALL-CAP GROWTH IN F 1006.36 80,247 85,520 84.98
"""
P3 = HEAD + """Private Equity
Description Property Code Book Value
57 Stars Global Opportunity Fund 3 L.P. 006080 5,814,933
"""
P4 = """Warburg Pincus Energy 006109 678,490
Upfront V, L.P. 006116 3,088,414
"""
P5 = "Form 5500 Annual Return/Report of Employee Benefit Plan\nPart I\n"


class _Page:
    def __init__(self, text):
        self._text = text

    def extract_text(self, **_):
        return self._text


class _Pdf:
    def __init__(self, texts):
        self.pages = [_Page(t) for t in texts]

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _setup(monkeypatch, texts):
    monkeypatch.setattr(pdfplumber, "open", lambda *_a, **_k: _Pdf(texts))


def test_finder_and_rows(monkeypatch):
    texts = [P1, P2, P3, P4, P5]
    _setup(monkeypatch, texts)
    o = sp.PLAN_PARSERS[PID]
    pages = sp.find_schedule_4i_pages("x.pdf", o["start_heading"], o["layout"])
    assert pages == [1, 2, 3, 4]
    r = sp.parse_schedule_4i_pages("x.pdf", pages, o["layout"], plan_id=PID)
    assert sp.is_trustworthy(r)
    rows = [x for p in r["pages"] for x in p["mapped_rows"]]
    by = {}
    for x in rows:
        by[x["asset_type"]] = by.get(x["asset_type"], 0) + float(x["current_value"])
    assert by == {"Bond": 4_132_917 + 436_586, "Mutual Fund": 3_877_569 + 85_520,
                  "Partnership Interest": 5_814_933 + 678_490 + 3_088_414}
    assert rows[0]["asset_identifier"] == "00287YCB3"


def test_stray_line_fails(monkeypatch):
    texts = [P1, P2, P3 + "Total Private Equity see note\n", P4]
    _setup(monkeypatch, texts)
    r = sp.parse_schedule_4i_pages("x.pdf", [1, 2, 3, 4], "investments_owned_sections", plan_id=PID)
    assert not sp.is_trustworthy(r)
