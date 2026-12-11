"""(2026-12-11) colon_heading_totals, NextEra Energy Employee Pension Plan 2025: rows
"[*] <name> <units> Shares <cost> <value>", a total label ending in a date, an amount
split before a comma, untotalled collateral sub-headings, and the grand total
"Total Investments (Held at End of Year)". Lines trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

HEAD = """NextEra Energy, Inc. Employee Pension Plan
EIN: 59-2449419, Plan #001
Schedule H, line 4i - Schedule of Assets (Held at end of year)
December 31, 2025
(a) (b), (c) (d) (e)
Identity of issue, borrower, lessor, or similar party Share/ Units Cost Current value
"""
P1 = HEAD + """Corporate Debt Instruments - Preferred - Securities on loan at December 31, 2025:
* UBS GROUP AG 144A VAR RT 08/11/2028 DD 08/12/22 100,000 Shares $ 100,000 $ 103,584
NATWEST GROUP PLC VAR RT 05/22/2028 DD 05/22/20 620,000 Shares 4,074,818 4,141,529
Total Corporate Debt Instruments - Preferred - Securities on loan at December 31, 2025 $ 4 ,174,818 $ 4,245,113
Limited Partnerships/Joint Venture Interests:
* A&Q SELECT SPC 150,491 Shares 150,000,000 205,093,374
* OZ OVERSEAS FD U/0359 2 Shares 4,333 -
See Independent Auditor's Report
50
"""
P2 = HEAD + """* APOLLO CREDIT OPP FD III LP 26,952 Shares - 26,952
Total Limited Partnerships/Joint Venture Interests $ 150,004,333 $ 205,120,326
Collateral held under securities lending agreement:
Certificate of Deposits:
BANK OF AMERICA NA 10/02/26 1,700,000 Shares $ 1,700,000 $ 1,700,123
Corporate Bonds
TOYOTA MOTOR CREDIT CORP 02/24/26 750,000 Shares 750,000 749,963
Total Collateral held under securities lending agreement $ 2,450,000 $ 2,450,086
Total Investments (Held at End of Year) $ 156,629,151 $ 211,815,525
* Party-in-interest
"""
PID = "592449419-001"


class _Page:
    def __init__(self, text):
        self._t = text
        self.chars = []

    def extract_text(self, **_):
        return self._t


def _open(monkeypatch, texts):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page(t) for t in texts]})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)
    monkeypatch.setattr(sp, "_drop_overlapping_spaces", lambda p: p)


def test_nextera_rows_totals_and_grand(monkeypatch):
    _open(monkeypatch, [P1, P2])
    r = sp.parse_schedule_4i_pages("x/ACK.pdf", [1, 2], "colon_heading_totals", PID)
    rows = [(x["investment_description"], x["asset_type"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert ("A&Q SELECT SPC", "Partnership Interest", 205093374.0) in rows
    assert ("APOLLO CREDIT OPP FD III LP", "Partnership Interest", 26952.0) in rows
    assert ("UBS GROUP AG 144A VAR RT 08/11/2028 DD 08/12/22", "Bond", 103584.0) in rows
    assert [s["heading"] for s in r["sections"]] == [
        "Corporate Debt Instruments - Preferred - Securities on loan at December 31, 2025",
        "Limited Partnerships/Joint Venture Interests",
        "Collateral held under securities lending agreement"]
    assert all(s["reconciled"] for s in r["sections"])
    assert r["grand_total"] == [156629151.0, 211815525.0]
    assert r["grand_reconciled"] is True and not r["unparsed"] and sp.is_trustworthy(r)


def test_nextera_pages_header_to_grand(monkeypatch):
    _open(monkeypatch, ["Notes to Financial Statements", P1, P2, "Schedule of Reportable Transactions"])
    o = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", o["start_heading"], o["layout"]) == [2, 3]
