"""(2026-12-11) shares_a_value: Henry Ford Health System Heritage 403(b) Plan 2025, pp.15-20.
Rows end "<shares> shares (a) [$] <value>"; wrapped names print their first part on the line
above; a bare "$ <value>" closes the category, and after the loans it is the grand total.
Pages trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

HEAD = """HENRY FORD HEALTH SYSTEM HERITAGE 403(b) PLAN
SCHEDULE OF ASSETS (HELD AT END OF YEAR){cont}
(Form 5500, Schedule H, Item 4i)
Interest or Similar Party and Par or Maturity Value) Cost Value
"""
P1 = HEAD.format(cont="") + """Registered Investment Companies:
American Funds Europacific Growth Fund A 168,770 shares (a) $ 10,212,266
* Fidelity Advisor Stock Select
Mid Cap Fund M 191,466 shares (a) 8,261,744
-13-
"""
P2 = HEAD.format(cont=" (CONTINUED)") + """Registered Investment Companies
(continued):
JPMorgan SmartRetirement Blend
2030 Fund, Class R6 4,023,358 shares (a) 116,757,863
Vanguard Federal Money Market
Investor Fund 33,430,852 shares (a) 33,430,852
$ 168,662,725
-17-
"""
P3 = HEAD.format(cont=" (CONTINUED)") + """Self-Directed Brokerage Accounts:
* Empower Self-Directed Brokerage Accounts Various participant-
directed holdings (a) $ 12,355,388
Notes Receivable from Participants:
* Participant loans Loans receivable; interest
rates ranging from 4.25
percent to 9.50 percent $ -0- 14,379,509
$ 195,397,622
*– Represents party-in-interest
"""
PID = "381357020-014"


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
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "shares_a_value", PID)


def test_rows_wrapped_names_and_types(monkeypatch):
    r = _parse(monkeypatch, [P1, P2, P3])
    rows = [(x["issuer_name"], x["asset_type"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("American Funds Europacific Growth Fund A", "Mutual Fund", 10212266.0),
        ("Fidelity Advisor Stock Select Mid Cap Fund M", "Mutual Fund", 8261744.0),
        ("JPMorgan SmartRetirement Blend 2030 Fund, Class R6", "Mutual Fund", 116757863.0),
        ("Vanguard Federal Money Market Investor Fund", "Money Market Fund", 33430852.0),
        ("Empower Self-Directed Brokerage Accounts Various participant-", "Self-Directed Brokerage Account",
         12355388.0),
    ]
    assert r["sections"][0]["reconciled"] is True
    assert r["grand_total"] == [195397622.0]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_category_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1, P2.replace("$ 168,662,725", "$ 168,663,725"), P3])
    assert not sp.is_trustworthy(r)


def test_pages_stop_at_footnote_before_second_copy(monkeypatch):
    _open(monkeypatch, ["Notes", P1, P2, P3, P1, P2, P3])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3, 4]
