"""(2026-12-11) caps_totals_pct: plan name + title + column header on every page, ALL-CAPS
section headings, rows "<name> <type label> <cost> <value> [<pct>%]", "TOTAL <heading>" lines
that may roll up earlier sections, "TOTAL INVESTMENTS $ <cost> $ <value>" (Kaiser Foundation
Health Plan Retiree Health and Welfare Plan). Pages trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

PID = "941340523-580"
HEAD = """Kaiser Foundation Health Plan, Inc.
Retiree Health and Welfare Plan
Employer Identification Number: 94-1340523, Plan Number: 580
Schedule H, Line 4(i) – Schedule of Assets (Held at End of Year)
December 31, 2025
(c)
Description of Investment
(b) Including Maturity Date (e)
Identity of Issue, Borrower Rate of Interest, Collateral (d) Current
(a) Lessor, or Similar Party Par, or Maturity Value Cost Value
"""
P1 = HEAD + """CASH
EURO CURRENCY $ 871,580 $ 872,044 0.02%
US DOLLAR (8,225,999) (8,225,999) -0.14%
TOTAL CASH (7,354,419) (7,353,955)
CASH EQUIVALENT
* SSC GOVERNMENT MM GVMXX STIF-TYPE INSTRUMENT 12,853,996 12,853,996 0.23%
TOTAL CASH AND CASH EQUIVALENTS 5,499,577 5,500,041
COMMON AND PREFERRED STOCKS
LONG DURATION CORP BD PORTFOLI MUTUAL FUNDS MUTUAL FUNDS 1,017,208,603 1,094,168,407 19.21%
PIMCO FDS SHORT TERM FLTG NAV MUTUAL FUND MUTUAL FUNDS 3,132,417 3,132,417 0.05%
TOTAL COMMON AND PREFERRED STOCKS 1,020,341,020 1,097,300,824
16
"""
P2 = HEAD + """AGENCY BONDS
FNMA POOL 4.0 MORTGAGE FNMA 25,899,232 26,049,927 0.46%
TOTAL AGENCY BONDS 2 5,899,232 2 6,049,927
ABSOLUTE RETURN AND OTHER INVESTMENTS
JANCHOR PARTNER B 216 LMTD PARTNRSHIP UNTS 289,606 221,138
317UB7ZA5 PIMCO SWAPTION 3.5475 CALL USD 20260 OP-FIXED INCOME ( 5,368) -
TOTAL ABSOLUTE RETURN AND OTHER INVESTMENTS 284,238 221,138
TOTAL INVESTMENTS $ 1,046,024,067 $ 1,129,071,930
* Represents a party-in-interest as defined by ERISA.
17
"""


class _Page:
    def __init__(self, text):
        self._t = text
        self.chars = [{"upright": False}]

    def extract_text(self, **_):
        return self._t


def _open(monkeypatch, texts):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page(t) for t in texts]})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)


def _parse(monkeypatch, texts):
    _open(monkeypatch, texts)
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "caps_totals_pct", PID)


def test_rows_typed_by_label_and_totals_reconcile(monkeypatch):
    r = _parse(monkeypatch, [P1, P2])
    rows = [(x["issuer_name"], x["asset_type"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("EURO CURRENCY", "Cash", 872044.0),
        ("US DOLLAR", "Cash", -8225999.0),
        ("SSC GOVERNMENT MM GVMXX", "Short-Term Investment Fund", 12853996.0),
        ("LONG DURATION CORP BD PORTFOLI", "Mutual Fund", 1094168407.0),
        ("PIMCO FDS SHORT TERM FLTG NAV", "Mutual Fund", 3132417.0),
        ("FNMA POOL 4.0", "Bond", 26049927.0),
        ("JANCHOR PARTNER B 216", "Partnership Interest", 221138.0),
    ]
    assert all(s["reconciled"] for s in r["sections"])
    assert r["grand_total"] == [1129071930.0]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_grand_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1, P2.replace("$ 1,129,071,930", "$ 1,129,071,999")])
    assert not sp.is_trustworthy(r)


def test_pages_from_header_to_total_investments(monkeypatch):
    _open(monkeypatch, ["Retiree Health and Welfare Plan\nTable of contents\n"
                        "Schedule H, Line 4(i) – Schedule of Assets (Held at End of Year) 16", P1, P2, "Notes"])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3]
