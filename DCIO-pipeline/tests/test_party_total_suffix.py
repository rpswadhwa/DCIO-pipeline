"""(2026-12-11) party_total_suffix: "[*] <party> <investment> (1) [$] <value>" rows under headings
closed by "<heading> total <value>"; title on the first page only; the second printed copy after
the bare "$ <value>" grand total is not read (Chubb US 401(k) Plan 2025). Pages trimmed from the
real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

P1 = """Chubb US 401(k) Plan
Supplemental Schedule of Assets (Held at End of Year), Schedule H, Line 4(i)
Plan ID 95-2371728, Plan No: 105
December 31, 2025
(c)
(b) Description of Investment (e)
Identity of Issue, Borrower Including Maturity Date, Rate of Interest, (d) Current
(a) Lessor or Similar Party Collateral, Par or Maturity Value Cost Value
Common collective trusts
T. Rowe Price T. Rowe Price Retirement 2035 Fund (1) $ 393,990,120
T. Rowe Price T. Rowe Price Stable Value Common Trust Fund (1) 136,356,313
Common collective trusts total 530,346,433
Mutual funds
Vanguard Vanguard Institutional Index Fund (1) $ 986,417,613
Vanguard Vanguard Treasury Money Market Fund (1) 124,146,972
Vanguard Inflation-Protected Securities Fund
Vanguard Institutional Shares (1) 59,107,366
Mutual funds total 1,169,671,951
Separately managed accounts
T. Rowe Price NVIDIA CORP (1) $ 68,655,502
15
"""
P2 = """Chubb US 401(k) Plan
PIMCO Interest Bearing Cash and Net Payable (1) (57,981)
Separately managed accounts total 68,597,521
* Notes receivable from participants 4.25% - 9.50% maturing 2026 through 2035 -0- 45,425,929
Self-Directed Brokerage Account
* Fidelity Brokeragelink Self-directed brokerage account (1) $ 160,192,019
Self-directed brokerage account total 160,192,019
$ 1,974,233,853
This schedule was prepared from data certified by the Trustee as complete and accurate.
19
"""
PID = "952371728-105"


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
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "party_total_suffix", PID)


def test_rows_split_and_typed(monkeypatch):
    r = _parse(monkeypatch, [P1, P2])
    rows = [(x["issuer_name"], x["investment_description"], x["asset_type"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("T. Rowe Price", "T. Rowe Price Retirement 2035 Fund", "Common/Collective Trust Fund", 393990120.0),
        ("T. Rowe Price", "T. Rowe Price Stable Value Common Trust Fund", "Stable Value Fund", 136356313.0),
        ("Vanguard", "Vanguard Institutional Index Fund", "Mutual Fund", 986417613.0),
        ("Vanguard", "Vanguard Treasury Money Market Fund", "Money Market Fund", 124146972.0),
        ("Vanguard", "Inflation-Protected Securities Fund Vanguard Institutional Shares", "Mutual Fund", 59107366.0),
        ("T. Rowe Price", "NVIDIA CORP", "Separate Account", 68655502.0),
        ("PIMCO", "Interest Bearing Cash and Net Payable", "Separate Account", -57981.0),
        ("Fidelity Brokeragelink", "Self-directed brokerage account", "Self-Directed Brokerage Account", 160192019.0),
    ]
    assert r["grand_total"] == [None, 1974233853.0]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_section_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1.replace("total 1,169,671,951", "total 1,169,672,951"), P2])
    assert r["grand_reconciled"] is False and not sp.is_trustworthy(r)


def test_second_copy_not_read(monkeypatch):
    _open(monkeypatch, ["Notes to financial statements", P1, P2, P1, P2])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3]
