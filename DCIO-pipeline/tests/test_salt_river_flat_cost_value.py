"""(2026-12-12) Salt River Project Employees' Retirement Plan 2025 (flat_cost_value):
printed type labels typed and cut from names, a units column, a labeled total with
a blank units column, bare page numbers."""
import pdfplumber
import src.schedule_4i_text_parser as sp

PID = "860053220-335"
HEAD = """Salt River Project Employees' Retirement Plan
EIN: 85-0053220
Plan: 335
Schedule H, Line 4i - Schedule of Assets (Held at End of Year)
Plan Year Ending December 31, 2025
(c)Description of Investment
(a) (b) Identity of issue, borrower, lesssor or similar party maturity value Units (d)Cost (e)Current Value
"""
P1 = HEAD + """ABBOTT LABS 4.9% DUE 11-30-2046 Corporate Bonds 3,600,000 4,305,236.14 3,400,041.28
CF ARCHIPELAGO HOLDINGS LTD CLASS A SHARES Hedge Equity 1,250,589 34,121,869.54 74,337,986.01
CF PRISA FD Real Estate 1,792 130,887,109.56 147,217,591.11
17
"""
P2 = HEAD + """FUT MAR 26 10 YR T-NOTES Fixed Income Derivatives - Futures 37 4,174,640.81 4,160,187.50
FUT MAR 26 10 YR T-NOTES Fixed Income Futures (37) (4,174,640.81) (4,160,187.50)
MFB NT COLLECTIVE EAFE INDEX FUND-NON LENDING Funds - Common Stock 322,124 111,251,909.01 187,582,785.22
MFO DFA EMERGING MARKETS VALUE Funds - Common Stock 2,256,046 60,486,413.64 83,970,019.84
SRP Employees' Retirement Plan Total Investments $ 341,052,537.89 $ 496,508,423.46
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
    monkeypatch.setattr(sp, "_upright_text", lambda page, *_a: page.extract_text())
    o = sp.PLAN_PARSERS[PID]
    pages = sp.find_schedule_4i_pages("x.pdf", o["start_heading"], o["layout"])
    return pages, sp.parse_schedule_4i_pages("x.pdf", pages, o["layout"], plan_id=PID)


def test_ties_types_and_cuts_labels(monkeypatch):
    pages, r = _run(monkeypatch, ["Notes to financial statements\n", P1, P2, "Schedule MB\n"])
    assert pages == [2, 3]
    assert r["unparsed"] == [] and r["grand_reconciled"] is True and sp.is_trustworthy(r)
    rows = {x["investment_description"]: x for p in r["pages"] for x in p["mapped_rows"]}
    assert rows["CF ARCHIPELAGO HOLDINGS LTD CLASS A SHARES"]["asset_type"] == "Hedge Fund"
    assert rows["CF PRISA FD"]["asset_type"] == "Real Estate"
    assert rows["MFB NT COLLECTIVE EAFE INDEX FUND-NON LENDING"]["asset_type"] == "Common/Collective Trust Fund"
    assert rows["MFO DFA EMERGING MARKETS VALUE"]["asset_type"] == "Mutual Fund"
    assert rows["ABBOTT LABS 4.9% DUE 11-30-2046"]["asset_type"] == "Bond"
    assert float(rows["CF PRISA FD"]["par_value"]) == 1792


def test_label_cut_plan_only():
    assert [pid for pid, o in sp.PLAN_PARSERS.items() if "label_cut" in o] == [PID]


def test_dropped_row_fails(monkeypatch):
    p1 = P1.replace("CF PRISA FD Real Estate 1,792 130,887,109.56 147,217,591.11\n", "")
    _, r = _run(monkeypatch, [p1, P2])
    assert not sp.is_trustworthy(r)
