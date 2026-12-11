"""(2026-12-11) type_label_totals: U.S. Bank print in thousands, header on the first page only, each
row ending "<type label> [$] <cost> [$] <value>" (Medtronic Retirement Plan Master Trust 2025).
Pages trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

P1 = """SUPPLEMENTAL SCHEDULE
Medtronic Retirement Plan Master Trust Fund
Schedule H, line 4i - Schedule of Assets (Held at End of Year)
Plan 008
Identity of issue, borrower, lessor or similar party maturity value Cost Current value
(in 000's) (in 000's)
SHORT-TERM INVESTMENTS
FIRST AMER GOVT OBLIG FUND CL Z Money Market $ 75,004 $ 75,004
CUSIP: 31846V567
SHORT-TERM INVESTMENTS $ 75,004 $ 75,004
EQUITY COMMINGLED TRUSTS
* MEDTRONIC RET - WALTER SCOTT SHADOW Equity Commingled Trusts $ 189,019 $ 227,583
ACADIAN INTERNATIONAL SMALL CAP FUND Equity Commingled Trusts 58,258 139,105
UBS EMERGING MARKETS EQUITY OPPORTUNITY COLLECTIVE
FUND Equity Commingled Trusts 60,000 70,671
TOTAL EQUITY COMMINGLED TRUSTS $ 307,277 $ 437,359
PARTNERSHIPS UNITS
ADAGE CAPITAL PARTNERS LP Partnership Units $ 35,475 $ 422,823
"""
P2 = """MARATHON SECURED PRIVATE STRATEGIES OFFSHORE FUND
III LP Partnership Units 7,200 7,902
ADAMS STREET PARTNERS 2007 DIRECT FUND LP Partnership Units — 63
TOTAL PARTNERSHIP UNITS $ 42,675 $ 430,788
TOTAL PLAN INVESTMENTS AT APRIL 30, 2025 $ 424,956 $ 943,151
* Denotes party-in-interest
"""
PID = "410793183-008"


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
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "type_label_totals", PID)


def test_rows_typed_by_label_and_registry(monkeypatch):
    r = _parse(monkeypatch, [P1, P2])
    rows = [(x["issuer_name"], x["asset_type"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("FIRST AMER GOVT OBLIG FUND CL Z", "Money Market Fund", 75004000.0),
        ("MEDTRONIC RET - WALTER SCOTT SHADOW", "Common/Collective Trust Fund", 227583000.0),
        ("ACADIAN INTERNATIONAL SMALL CAP FUND", "103-12 Investment Entity", 139105000.0),
        ("UBS EMERGING MARKETS EQUITY OPPORTUNITY COLLECTIVE FUND", "Common/Collective Trust Fund", 70671000.0),
        ("ADAGE CAPITAL PARTNERS LP", "Partnership Interest", 422823000.0),
        ("MARATHON SECURED PRIVATE STRATEGIES OFFSHORE FUND III LP", "Partnership Interest", 7902000.0),
        ("ADAMS STREET PARTNERS 2007 DIRECT FUND LP", "Partnership Interest", 63000.0),
    ]
    # the label is the type, never the description (it out-scored real fund names)
    assert all(x["investment_description"] == "" for p in r["pages"] for x in p["mapped_rows"])
    assert [s["heading"] for s in r["sections"]] == ["SHORT-TERM INVESTMENTS", "EQUITY COMMINGLED TRUSTS",
                                                      "PARTNERSHIPS UNITS"]
    assert r["grand_total"] == [424956000.0, 943151000.0]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_section_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1, P2.replace("$ 42,675 $ 430,788", "$ 42,675 $ 440,788")])
    assert r["grand_reconciled"] is False and not sp.is_trustworthy(r)


def test_pages_from_header_to_grand_total(monkeypatch):
    _open(monkeypatch, ["Schedule H, line 4j - Reportable Transactions", P1, P2, "Acquired and Disposed"])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3]
