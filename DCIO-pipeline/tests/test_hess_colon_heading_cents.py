"""(2026-12-12) Hess Corporation Employees' Pension Plan 2025 (colon_heading_totals):
colon-less headings, "Total <heading> <shares> <cost> <value>" totals and amounts in
cents (plan options cents_amounts / totals_with_units)."""
import pdfplumber
import src.schedule_4i_text_parser as sp

PID = "134921002-333"
HDR = ("Hess Corporation Employees' Pension Plan\nEIN #13-4921002\n"
       "Schedule H, Line 4i – Schedule of Assets (Held at End of Year)\n"
       "Identity of Issue, Borrower, Lessor or similar party, and Description of Investment\n"
       "including Maturity Date, Rate of Interest, Collateral, Par, or Maturity Value Shares Cost Current Value\n")
P1 = HDR + """Corporate Stock – Preferred
BOEING CO 1,485.00 75,430.11 102,554.10
Total Corporate Stock – Preferred 1,485.00 75,430.11 102,554.10
Partnership/Joint Venture Interests
POMONA CAPITAL IX LP 6,969,702.38 6,969,702.38 14,146,405.00
ADAMS STREET 2006 DIRECT FUND, LP 822,097.00 822,097.00 0.00
64
"""
P2 = HDR + """POMONA CAPITAL X LP 24,714,091.95 24,714,091.95 29,832,840.00
Total Partnership/Joint Venture Interests 32,505,891.33 32,505,891.33 43,979,245.00
Value of Interest in Registered Investment Companies
MFC ISHARES TR RUSSELL 2000 VALUE ETF 18,485.00 3,076,721.88 3,349,666.85
Total Value of Interest in Registered Investment Companies 18,485.00 3,076,721.88 3,349,666.85
Total Investments 35,658,043.32 47,431,466.95
* Indicates party-in-interest to the Plan.
65
"""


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


def _run(monkeypatch, texts):
    monkeypatch.setattr(pdfplumber, "open", lambda *_a, **_k: _Pdf(texts))
    monkeypatch.setattr(sp, "_drop_overlapping_spaces", lambda page: page)
    return sp.parse_schedule_4i_pages("x.pdf", [1, 2], "colon_heading_totals", plan_id=PID)


def test_ties_with_cents_and_unit_totals(monkeypatch):
    r = _run(monkeypatch, [P1, P2])
    assert not r["unparsed"], r["unparsed"]
    assert sp.is_trustworthy(r) and r["grand_reconciled"] is True
    types = {s["heading"]: s["asset_type"] for s in r["sections"]}
    assert types["Partnership/Joint Venture Interests"] == "Partnership Interest"
    rows = [x for p in r["pages"] for x in p["mapped_rows"]]
    pomona = [x for x in rows if x["investment_description"].startswith("POMONA CAPITAL X")
              or x["issuer_name"].startswith("POMONA CAPITAL X")][0]
    assert float(pomona["current_value"]) == 29_832_840.00


def test_missing_row_fails(monkeypatch):
    r = _run(monkeypatch, [P1.replace("POMONA CAPITAL IX LP 6,969,702.38 6,969,702.38 14,146,405.00\n", ""), P2])
    assert not sp.is_trustworthy(r)


def test_finder_stops_at_cents_grand_total():
    assert sp._CHT_GRAND_RE.search("Total Investments 1,748,844,470.60 2,025,546,898.29")
