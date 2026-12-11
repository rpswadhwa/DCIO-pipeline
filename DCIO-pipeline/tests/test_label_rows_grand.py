"""(2026-12-11) label_rows_grand: title + column header on every page, no sections, each row
"[*] <name> <type label>[,] [<rate>%, <date>,] [<shares>] [$] <cost> [$] <value>", bare grand
total (U.S. Retirement Plan 2025, Northern Trust print). Pages trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

HEAD = """U.S. Retirement Plan
Schedule H, line 4i - Schedule of Assets (Held at End of Year)
December 31, 2025
________________________________________
(c) Description of investment, including maturity date,
rate of interest, collateral, par or maturity value and (e) Current
(a) (b) Identity of issue, borrower, lessor, or similar party shares (d) Cost value
"""
FOOT = """The information on this schedule has been certified as to its completeness and accuracy by The Northern Trust Company, Trustee.
35
"""
P1 = HEAD + """ALEUTIAN FUND LTD Commingled fund $ 60,000,000 $ 83,132,478
INTERNATIONAL VALUE INSTITUTIONAL SERIES Commingled fund 40,000,100 64,451,757
NISA LONG CREDIT FUND Common collective trusts 3,218,897 53,900,000
CHUBB LTD ORD CHF24.15 Common stock, 1,118 324,706 348,950
""" + FOOT
P2 = HEAD + """HERCULES INC 6.5% DUE 06-30-2029 Corporate debt instruments, 6.5%, 06/30/2029, 280,000 229,286 280,700
PRISA Real estate 1 31,342,292
UNITED STATES TREAS BDS 4.375% DUE 12-31-2029 US Government Securities, 4.375%, 12/31/2029, 25,000,000 24,973,633 25,685,547
$ 128,746,623 $ 259,141,724
* Party-in-interest
""" + FOOT
PID = "221594774-001"


class _Page:
    chars = []

    def __init__(self, text):
        self._t = text

    def extract_text(self, **_):
        return self._t


def _open(monkeypatch, texts):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page(t) for t in texts]})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)


def _parse(monkeypatch, texts):
    _open(monkeypatch, texts)
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "label_rows_grand", PID)


def test_rows_typed_by_label_and_registry(monkeypatch):
    r = _parse(monkeypatch, [P1, P2])
    rows = [(x["issuer_name"], x["asset_type"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("ALEUTIAN FUND LTD", "Partnership Interest", 83132478.0),
        ("INTERNATIONAL VALUE INSTITUTIONAL SERIES", "103-12 Investment Entity", 64451757.0),
        ("NISA LONG CREDIT FUND", "Common/Collective Trust Fund", 53900000.0),
        ("CHUBB LTD ORD CHF24.15", "Common Stock", 348950.0),
        ("HERCULES INC 6.5% DUE 06-30-2029", "Bond", 280700.0),
        ("PRISA", "Separate Account", 31342292.0),
        ("UNITED STATES TREAS BDS 4.375% DUE 12-31-2029", "Bond", 25685547.0),
    ]
    bond = r["pages"][1]["mapped_rows"][0]
    assert (bond["interest_rate"], bond["maturity_date"], bond["units_or_shares"]) == ("6.5", "06/30/2029", "280,000")
    assert r["grand_total"] == [128746623.0, 259141724.0]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_grand_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1, P2.replace("$ 259,141,724", "$ 259,141,999")])
    assert r["grand_reconciled"] is False and not sp.is_trustworthy(r)


def test_unparsed_line_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1.replace("ALEUTIAN FUND LTD Commingled", "ALEUTIAN FUND LTD Mystery"), P2])
    assert r["unparsed"] and not sp.is_trustworthy(r)


def test_pages_from_header_to_grand_total(monkeypatch):
    _open(monkeypatch, ["U.S. Retirement Plan\nSchedule of 401(h) Account", P1, P2,
                        "U.S. Retirement Plan\nSchedule H, line 4i - Schedule of Assets (Acquired and Disposed of Within Year)"])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3]
