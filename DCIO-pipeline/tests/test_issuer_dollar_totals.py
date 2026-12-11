"""(2026-12-11) issuer_dollar_totals: issuer-section 4i with bare "$ <total>" lines (Wellington
Retirement and Pension Plan 2025). Types come from the registry; the repeated page is skipped.
Pages trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

HEAD = ("Wellington Retirement and Pension Plan\nSchedule H, line 4i - Schedule of Assets\n"
        "(Held At End of Year) December 31, 2025\n(a) (b) (c) (d) (e)\n"
        "Identity of Issuer, Borrower, Lessor or Similar\nDescription of Investment Shares Current Value\nParty\n")
VG = HEAD + """Vanguard Group of Investment Companies
*Vanguard Group of Investment Companies Cash Reserves Federal MM 213,365,842 213,365,842
*Vanguard Group of Investment Companies Institutional Index 625,930 345,556,962
*Vanguard Group of Investment Companies Retirement Savings Trust(1) 18,795,808 18,795,808
$577,718,612
13
"""
SS = HEAD + """State Street Investment Management
State Street Investment Management Target Retirement 2035 9,188,557 189,072,933
$ 189,072,933
*Notes Receivable from Participants
Notes Receivable from Participants, 3.99% -
9.50%
Maturities ranging from 1/28/26 to 9/2/55 $6,676,021
$773,467,566
* Party-in-interest investments.
(1) Collective investment trust administered by the Vanguard Fiduciary Trust Company.
Cost column has been omitted for participant-directed investments.
15
"""


class _Page:
    def __init__(self, text):
        self._t = text

    def extract_text(self):
        return self._t


def _fake(monkeypatch, texts):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page(t) for t in texts]})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)


def _parse(monkeypatch, texts):
    _fake(monkeypatch, texts)
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "issuer_dollar_totals",
                                      "300835489-003")


def test_sections_typed_from_registry_and_repeat_skipped(monkeypatch):
    r = _parse(monkeypatch, [VG, SS, VG, SS])          # the filer printed the schedule twice
    rows = [(x["issuer_name"], x["asset_type"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("Vanguard Group of Investment Companies Cash Reserves Federal MM", "Money Market Fund", 213365842.0),
        ("Vanguard Group of Investment Companies Institutional Index", "Mutual Fund", 345556962.0),
        ("Vanguard Group of Investment Companies Retirement Savings Trust", "Common/Collective Trust Fund",
         18795808.0),
        ("State Street Investment Management Target Retirement 2035", "Common/Collective Trust Fund", 189072933.0),
    ]
    assert r["grand_total"] == [None, 773467566.0]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_section_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [VG.replace("$577,718,612", "$577,719,612"), SS])
    assert not r["grand_reconciled"] and not sp.is_trustworthy(r)


def test_pages_are_the_titled_run(monkeypatch):
    _fake(monkeypatch, ["Form 5500", VG, SS, VG, SS, "Notes to financial statements"])
    opts = sp.PLAN_PARSERS["300835489-003"]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3, 4, 5]
