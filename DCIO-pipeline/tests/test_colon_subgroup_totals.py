"""(2026-12-11) colon_subgroup_totals: category headings ending ":", wrapped sub-group headings,
"Total ... within ..." sub-group totals and category totals that wrap to the amount line, a
stand-alone row between categories, wrapped notes receivable (loans), thousands (Intermountain
Health 401(k) Plan 2025). Pages trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

HEAD = """Intermountain Health 401(k) Plan
Schedule H, Line 4i – Schedule of Assets (Held at End of Year)
December 31, 2025
(Dollars in Thousands)
Description of investment including
Identity of issuer, borrower, maturity date, rate of interest, par or Current
lessor or similar party maturity value value
"""
P1 = HEAD + """Money market fund:
Emerging Market, International, and Target Date
Funds:
The Vanguard Group Vanguard Federal Money Market Admiral Fund $ 28,932
Total money market funds 28,932
Registered investment company funds:
Dodge and Cox Dodge and Cox Stock X Fund 576,507
Emerging Market, International, and Target Date
Funds:
Artisan Partners Artisan International Value Fund Institutional
Class 394,419
GMO GMO Resources Fund - Class R6 53,140
Total registered investment company funds
within Emerging Markets, International,
and Target Date Funds 447,559
15
"""
P2 = HEAD + """Tygh Capital Management Company Tygh Small Company Growth Fund 321,069
Total registered investment company funds 1,345,135
* Charles Schwab Bank – various Self-directed accounts 516,375
* Various participants Notes receivable from participants, interest
rates range from 4.25% to 9.50% and
mature through April 2038 89,875
$ 1,980,317
* Party-in-interest to the Plan
"""
PID = "870269232-002"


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
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "colon_subgroup_totals", PID)


def test_rows_split_and_typed(monkeypatch):
    r = _parse(monkeypatch, [P1, P2])
    rows = [(x["issuer_name"], x["investment_description"], x["asset_type"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("The Vanguard Group", "Vanguard Federal Money Market Admiral Fund", "Money Market Fund", 28932000.0),
        ("Dodge and Cox", "Dodge and Cox Stock X Fund", "Mutual Fund", 576507000.0),
        ("Artisan Partners", "Artisan International Value Fund Institutional Class", "Mutual Fund", 394419000.0),
        ("GMO", "GMO Resources Fund - Class R6", "Mutual Fund", 53140000.0),
        ("Tygh Capital Management Company", "Tygh Small Company Growth Fund", "Mutual Fund", 321069000.0),
        ("Charles Schwab Bank – various", "Self-directed accounts", "Self-Directed Brokerage Account", 516375000.0),
    ]
    assert r["grand_total"] == [None, 1980317000.0]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_subgroup_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1.replace("Funds 447,559", "Funds 447,659"), P2])
    assert r["grand_reconciled"] is False and not sp.is_trustworthy(r)


def test_grand_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1, P2.replace("$ 1,980,317", "$ 1,980,417")])
    assert r["grand_reconciled"] is False and not sp.is_trustworthy(r)


def test_pages_from_title_to_grand_total(monkeypatch):
    _open(monkeypatch, ["Notes", P1, P2, "Plan Name INTERMOUNTAIN HEALTH 401(K) PLAN"])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3]
