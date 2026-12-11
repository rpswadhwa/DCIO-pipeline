"""(2026-12-11) type_phrase_xx: ManTech International 401(k) Plan 2025, p.19. Rows end
"<type phrase> xx [$] <value>"; a bare amount closes each block (split digit rejoined);
loans and their continuation are not emitted; "* Denotes" ends the schedule. Page trimmed
from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

PAGE = """ManTech International 401(k) Plan
Plan Number: 002
Schedule H, line 4i-Schedule of Assets (Held at End of Year)
As of December 31, 2025
(a) or similar party par, or maturity value) Cost Value
* Fidelity Brokerage Link - Cash Fund Interest-bearing cash xx $ 4,459,306
* Fidelity Government Money Market Interest-bearing cash xx 615,678
5,074,984
Allspring Special Small Cap Value Fund Interest in registered investment companies xx 16,914,253
* Fidelity Freedom Index 2030 Interest in registered investment companies xx 1,171,902,021
1 ,188,816,274
* Fidelity Contrafund Pool Interest in common/collective trusts xx 180,774,330
SP 500 Index Pool Class E Interest in common/collective trusts xx 214,951,638
395,725,968
* Fidelity Brokerage Link Interest in other investments xx 19,399,280
* Participant Loans Interest rates ranging from 4.25% - 9.50%; $ - 18,809,944
maturity dates through September 2046
* Denotes a party-in-interest, as defined by ERISA
xx Not required as investment is participant-directed
17
"""
PID = "221852179-002"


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
    return sp.parse_schedule_4i_pages("x/ACK.pdf", [1], "type_phrase_xx", PID)


def test_rows_typed_by_phrase_and_registry(monkeypatch):
    r = _parse(monkeypatch, PAGE)
    rows = [(x["issuer_name"], x["asset_type"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("Fidelity Brokerage Link - Cash Fund", "Cash", 4459306.0),
        ("Fidelity Government Money Market", "Money Market Fund", 615678.0),
        ("Allspring Special Small Cap Value Fund", "Mutual Fund", 16914253.0),
        ("Fidelity Freedom Index 2030", "Mutual Fund", 1171902021.0),
        ("Fidelity Contrafund Pool", "Common/Collective Trust Fund", 180774330.0),
        ("SP 500 Index Pool Class E", "Common/Collective Trust Fund", 214951638.0),
        ("Fidelity Brokerage Link", "Self-Directed Brokerage Account", 19399280.0),
    ]
    assert [s["reconciled"] for s in r["sections"]] == [True, True, True, None]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_block_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, PAGE.replace("1 ,188,816,274", "1 ,188,817,274"))
    assert not sp.is_trustworthy(r)


def test_unknown_line_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, PAGE.replace("Interest in common/collective trusts xx 180,774,330",
                                         "Interest in pooled accounts xx 180,774,330"))
    assert r["unparsed"] and not sp.is_trustworthy(r)


def test_page_with_title_and_columns(monkeypatch):
    _open(monkeypatch, ["Schedule H, line 4i-Schedule of Assets (Held at End of Year) ....... 17", "Notes", PAGE])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [3]
