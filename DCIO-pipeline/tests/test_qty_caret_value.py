"""(2026-12-11) qty_caret_value: "<name> <qty><name again> ^ <value>" rows under category headings,
closed by "[TOTAL ]<heading> <amount>"; cash rows before any heading are closed by an amount-less
TOTAL line (Gundersen Lutheran Employees' Retirement Plan 2025). Pages trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

HEAD = """GUNDERSEN LUTHERAN EMPLOYEES' RETIREMENT PLAN
SCHEDULE H, LINE 4i - SCHEDULE OF ASSETS (HELD AT END OF YEAR)
PLAN #002
(a) (b) (c) (d) (e)
IDENTITY OF ISSUE, BORROWER, LESSOR OR SIMILAR PARTY QUANTITY collateral, par or maturity value COST CURRENT VALUE
--- ------------------------------------------------------------------- ------------------------------ ------- -------
"""
P1 = HEAD + """CASH 845,987.22CASH ^ $ 845,987.22
TOTAL NON-INTEREST BEARING CASH
U.S Government Securities
US Treasury Bill 2,000,000.00US Treasury Bill ^ 2,000,000.00
Government National Mortgage A 636621 389.08Government National Mortgage A 636621 ^ 3 88.46
TOTAL U.S GOVERNMENT SECURITIES 2,000,388.46
CORPORATE STOCKS (OTHER THAN EMPLOYER SECURITIES) – COMMON
Adobe Inc 4,300.00Adobe Inc ^ 1,504,957.00
- 17 -
"""
P2 = HEAD + """CORPORATE STOCKS (OTHER THAN EMPLOYER SECURITIES) – COMMON 1,504,957.00
VALUE OF INTEREST IN REGISTERED INVESTMENT COMPANIES
Vanguard Extended Market Index Fund Instl Plus 1860 781,917.75Vanguard Extended Market Index Fund Instl Plus 1860 ^ 306,050,424.57
First Am Gov Oblig Z 8,807,314.37First Am Gov Oblig Z ^ 8,807,314.37
TOTAL VALUE OF INTEREST IN REGISTERED INVESTMENT COMPANIES 314,857,738.94
* Notes Receivable from Participants Interest Rates of 3.25% to 9.25% ^ 279,227.30
TOTAL ASSETS $ 3 19,488,298.92
* Represents party-in-interest transactions
^ Cost information is not required for participant-directed investments
"""
PID = "391606449-002"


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
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "qty_caret_value", PID)


def test_rows_typed_by_section_and_registry(monkeypatch):
    r = _parse(monkeypatch, [P1, P2])
    rows = [(x["issuer_name"], x["asset_type"], x["units_or_shares"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("CASH", "Cash", "845987.22", 845987.22),
        ("US Treasury Bill", "Bond", "2000000.00", 2000000.0),
        ("Government National Mortgage A 636621", "Bond", "389.08", 388.46),
        ("Adobe Inc", "Common Stock", "4300.00", 1504957.0),
        ("Vanguard Extended Market Index Fund Instl Plus 1860", "Mutual Fund", "781917.75", 306050424.57),
        ("First Am Gov Oblig Z", "Money Market Fund", "8807314.37", 8807314.37),
    ]
    assert [s["heading"] for s in r["sections"]][0] == "NON-INTEREST BEARING CASH"
    assert r["grand_total"] == [None, 319488298.92]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_section_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1.replace("2,000,388.46", "2,001,388.46"), P2])
    assert r["grand_reconciled"] is False and not sp.is_trustworthy(r)


def test_grand_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1, P2.replace("$ 3 19,488,298.92", "$ 319,489,298.92")])
    assert r["grand_reconciled"] is False and not sp.is_trustworthy(r)


def test_pages_from_title_to_total_assets(monkeypatch):
    toc = "15-23 Schedule H, Line 4i - Schedule of Assets (Held at End of Year)"
    _open(monkeypatch, [toc, P1, P2, "SCHEDULE H, LINE 4i, SCHEDULE OF ASSETS (HELD AT END OF YEAR)*"])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3]
