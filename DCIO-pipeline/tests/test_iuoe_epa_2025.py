"""(2026-12-12) IUOE Pension Fund of Eastern Pennsylvania and Delaware 2025
(colon_heading_totals plan options): "(continued):" headings carry on, a wrapped
"Total United States Government and" line joins its amounts, and "Short term
investments" opens a category without a colon."""
import pdfplumber
import src.schedule_4i_text_parser as sp

PID = "236405239-001"
HEAD = """Form 5500, Schedule H, Line 4i EIN No: 23-6405239
(a) (b) (c) (d) (e)
Issuer, Borrower Rate of Interest, Collateral, Par or Maturity Value Cost Value
Shares/ Interest Maturity
Type Principal Rate Date
"""
P1 = HEAD + """Common stock:
3m Co 793 $ 102,368 $ 126,959
- 28 -
"""
P2 = HEAD + """Common stock (continued):
Apple Inc 37,631 9,486,724 10,230,364
Total common stock 9,589,092 10,357,323
United States Government and
Government Agency obligations:
FHLB Bond 690,000 4.540 04/17/30 690,000 690,298
Total United States Government and
Government Agency obligations 690,000 690,298
Short term investments
Cash 6,896 6,896 6,897
Total money market mutual funds 6,896 6,897
Total investments $ 10,285,988 $ 11,054,518
* A party-in-interest as defined by ERISA.
- 29 -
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
    monkeypatch.setattr(sp, "_drop_overlapping_spaces", lambda page: page)
    monkeypatch.setattr(pdfplumber, "open", lambda *_a, **_k: _Pdf(texts))
    return sp.parse_schedule_4i_pages("x.pdf", [1, 2], "colon_heading_totals", plan_id=PID)


def test_ties(monkeypatch):
    r = _run(monkeypatch, [P1, P2])
    assert sp.is_trustworthy(r) and r["grand_reconciled"] is True, r["unparsed"]
    assert [s["heading"] for s in r["sections"]] == [
        "Common stock", "United States Government and Government Agency obligations", "Short term investments"]
    types = [s["asset_type"] for s in r["sections"]]
    assert types == ["Common Stock", "Bond", "Short-Term Investment Fund"]


def test_continued_heading_is_plan_option_only():
    assert {pid for pid, o in sp.PLAN_PARSERS.items() if o.get("continued_headings")} == {PID}
