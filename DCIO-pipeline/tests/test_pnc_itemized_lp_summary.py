"""(2026-12-12) PNC Pension Plan 2025: the 4i summary itemizes the limited partnerships
(in thousands) and attaches BNY's asset detail for everything else. Only the partnership
lines become rows; summary lines + partnerships must equal the printed grand total."""
import pdfplumber
import src.schedule_4i_text_parser as sp

PID = "251435979-002"

PAGE_19 = """The PNC Financial Services Group, Inc. Pension Plan
Schedule H, Line 4(i) - Schedule of Assets (Held at End of Year)
EIN: 25-1435979 Plan Number: 002
December 31, 2025
(Amounts in Thousands)
(b) (c)
(a) Identity of Issue, Borrower, Description of Investment Including Maturity Date, (d) (e)
Lessor or Similar Party Rate of Interest, Collateral, Par or Maturity Value Cost Current Value
* Assets held by The Bank of New York Mellon, N.A. Various (see attached) $ 4,588,124 $ 5,871,218
Less:
Adjustments to current value Various - (16,372)
Limited partnerships included above Limited partnerships (690,848) (887,124)
Limited partnerships:
Warburg Pincus Global Growth 14 LP 690,848 887,124
Oaktree Capital Management Opportunities Fund X - 3,664
HIG Realty Partners Onshore Fund III - 385
"""
PAGE_20 = """The PNC Financial Services Group, Inc. Pension Plan
Schedule H, Line 4(i) - Schedule of Assets (Held at End of Year)
EIN: 25-1435979 Plan Number: 002
(Amounts in Thousands)
Lessor or Similar Party Rate of Interest, Collateral, Par or Maturity Value Cost Current Value
$ 4,588,124 $ 5,858,895
* A party in interest as defined by ERISA
18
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
    return sp.parse_schedule_4i_pages("x.pdf", [1, 2], "itemized_lp_summary", plan_id=PID)


def test_rows_tie_to_grand_total(monkeypatch):
    r = _run(monkeypatch, [PAGE_19, PAGE_20])
    rows = [row for p in r["pages"] for row in p["mapped_rows"]]
    assert len(rows) == 3
    assert sp.is_trustworthy(r) and r["grand_reconciled"] is True
    assert sum(float(x["current_value"]) for x in rows) == 891_173_000
    assert {x["issuer_name"]: x["asset_type"] for x in rows}["HIG Realty Partners Onshore Fund III"] == "Real Estate"
    assert rows[0]["asset_type"] == "Partnership Interest"
    # The $5.87B custodian line is not a row.
    assert not any("Bank of New York" in x["issuer_name"] for x in rows)


def test_missing_partnership_fails(monkeypatch):
    r = _run(monkeypatch, [PAGE_19.replace("HIG Realty Partners Onshore Fund III - 385\n", ""), PAGE_20])
    assert not sp.is_trustworthy(r)
