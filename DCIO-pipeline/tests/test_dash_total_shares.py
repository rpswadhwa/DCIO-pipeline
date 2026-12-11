"""(2026-12-11) dash_total_shares: Consolidated Edison Thrift Savings Plan 2025 (pp.23-28). Categories
close on "Total – <category>" (amount maybe on the next line); stable value wrappers print name, then
"<rate>% <value>", then underlying funds; wrapped "*" rows join. Pages trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

HEAD = """The Consolidated Edison Thrift Savings Plan
EIN 13-5009340
Plan #004
Schedule of Assets (Held at End of Year) Supplemental Schedule
December 31, 2025 Form 5500, Schedule H, Line 4i
"""
P1 = HEAD + """Identity of Issuer/Description of
Investment Cost of Asset A Current Value
Guaranteed Insurance Contracts
GIC 39356G $2,631,969
MET39356G
5.08%
Maturity Date: 2/4/2028
GIC 39356H 1,699,466
MET39356H
Total – Guaranteed Insurance Contracts
$4,331,435
Guaranteed Synthetic Contracts
AMERICAN GEN AG1644135
3.32% $59,988,551
Instl Intermediate-Term Bond Fund
GIC VG23-106 CUSIP : 999585904
3.35% 48,455,432
Instl Short-Term Bond Fund
Total – Guaranteed Synthetic Contracts $ 108,443,983
A Cost not required
18
"""
P2 = HEAD + """Cost of
Identity of Issuer/Description of Investment Shares Asset A Current Value
Mutual Funds
* Vanguard Federal Money Market Fund $ 24,532,163
* Vanguard PRIMECAP Fund 4,269,896 789,546,457
Total – Mutual Funds $ 814,078,620
Common Collective Trusts
* Vanguard Institutional Extended Market Index
Trust — 32
* Vanguard Target Retirement Income Trust
Plus 2,001,037 124,884,740
Total – Common Collective Trusts $ 124,884,772
* Brokerage Accounts $ 242,615,864
* Consolidated Edison Common Stock 1,471,865 48,588,335
* Notes Receivable from Participants
3.75% to 9.00% 85,284,981
Total Assets Held at End of Year $ 1,428,227,990
* Denotes a party-in-interest
A Cost not required
21
"""
PID = "135009340-004"


class _Page:
    def __init__(self, text):
        self._t = text

    def extract_text(self):
        return self._t


def _open(monkeypatch, texts):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page(t) for t in texts]})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)


def _parse(monkeypatch, texts):
    _open(monkeypatch, texts)
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "dash_total_shares", PID)


def test_rows_typed_and_reconciled(monkeypatch):
    r = _parse(monkeypatch, [P1, P2])
    rows = [(x["issuer_name"], x["asset_type"], x["interest_rate"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("GIC 39356G", "Stable Value Fund", "", 2631969.0),
        ("GIC 39356H", "Stable Value Fund", "", 1699466.0),
        ("AMERICAN GEN AG1644135", "Stable Value Fund", "3.32", 59988551.0),
        ("GIC VG23-106 CUSIP : 999585904", "Stable Value Fund", "3.35", 48455432.0),
        ("Vanguard Federal Money Market Fund", "Money Market Fund", "", 24532163.0),
        ("Vanguard PRIMECAP Fund", "Mutual Fund", "", 789546457.0),
        ("Vanguard Institutional Extended Market Index Trust", "Common/Collective Trust Fund", "", 32.0),
        ("Vanguard Target Retirement Income Trust Plus", "Common/Collective Trust Fund", "", 124884740.0),
        ("Brokerage Accounts", "Self-Directed Brokerage Account", "", 242615864.0),
        ("Consolidated Edison Common Stock", "Employer Stock", "", 48588335.0),
    ]
    assert r["grand_total"] == [None, 1428227990.0]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_category_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1, P2.replace("$ 814,078,620", "$ 814,079,620")])
    assert r["grand_reconciled"] is False and not sp.is_trustworthy(r)


def test_pages_stop_at_grand_total(monkeypatch):
    _open(monkeypatch, ["Notes to Financial Statements", P1, P2, P1, P2])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3]
