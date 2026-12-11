"""(2026-12-11) ticker_cost_value: recordkeeper ticker print (Justworks 401(k) 2025, p.8). Lines are
"1<TICKER> [<rate>] <cost> <value>"; TOTALS is the grand total; loans and forfeitures after it are
not emitted. Types come from the registry. Page trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

PAGE = """SCHEDULE OF ASSETS (HELD AT END OF YEAR)
640000 Page 1 of 2
OGC Justworks Employment Group, LLC
01-JAN-25 to 31-DEC-25 08-JUN-26 11:32:25
INVESTMENT OPTION MATURITY DATE INTEREST RATE COST OF ASSETS CURRENT VALUE
1DGCXX 8,068,356.76 8,110,037.86
1FXAIX 1,340,379,318.25 1,605,120,112.47
1VTPSX 386,956,659.84 450,094,466.07
1SDBEMP 94,962,324.75 94,962,324.75
1SDBEMR 13,460,547.24 13,460,547.24
1GWNQ20 2.350 157,969,515.70 161,848,678.02
TOTALS 2,001,796,722.54 2,333,596,166.41
PARTICIPANT LOANS VARIOUS 3.25-10.5 35,450,195.49 35,553,524.02
FORFEITURES 4,269,182.59 4,346,745.57
Attachment to Form 5500, Schedule H, Part 4, Item I
"""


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


def _parse(monkeypatch, text):
    _open(monkeypatch, [text])
    return sp.parse_schedule_4i_pages("x/ACK.pdf", [1], "ticker_cost_value", "462283648-333")


def test_rows_typed_from_registry(monkeypatch):
    r = _parse(monkeypatch, PAGE)
    rows = [(x["issuer_name"], x["asset_type"], x["interest_rate"], round(float(x["current_value"]), 2))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("DGCXX", "Money Market Fund", "", 8110037.86),
        ("FXAIX", "Mutual Fund", "", 1605120112.47),
        ("VTPSX", "Mutual Fund", "", 450094466.07),
        ("SDBEMP", "Self-Directed Brokerage Account", "", 94962324.75),
        ("SDBEMR", "Self-Directed Brokerage Account", "", 13460547.24),
        ("GWNQ20", "Stable Value Fund", "2.350", 161848678.02),
    ]
    assert r["grand_total"] == [2001796722.54, 2333596166.41]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_total_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, PAGE.replace("2,333,596,166.41", "2,333,597,166.41"))
    assert r["grand_reconciled"] is False and not sp.is_trustworthy(r)


def test_unknown_line_before_totals_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, PAGE.replace("1FXAIX", "FXAIX"))
    assert r["unparsed"] and not sp.is_trustworthy(r)


def test_pages_from_title_to_totals(monkeypatch):
    _open(monkeypatch, ["Form 5500", "Notes", PAGE, "Signature page"])
    opts = sp.PLAN_PARSERS["462283648-333"]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [3]
