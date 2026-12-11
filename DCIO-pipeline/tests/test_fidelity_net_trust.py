"""(2026-12-11) fidelity_net_trust: Fidelity "Summary of Net Trust Assets" master-trust print (Comcast
2025). Pooled funds are a bare heading plus one-amount lines, netted into one row; types come from
the registry (Comcast's audit note). Pages trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

HEAD = ("03/27/2026 Master Trust: Comcast Corporation Employee PAGE: {n}\nSavings Plan Master Trust\n"
        "SUMMARY OF NET TRUST ASSETS\nTotal Plan Assets as of 12/31/2025\nShare Balance\n"
        "Fund Name 12/31/2025 Historical Cost Price Total Market Value\n")
P1 = HEAD.format(n=1) + """BROKERAGELINK
FIDELITY FUND $94,165,773.39
COMMON STOCK $54,593.22 $47,582.48
OTHER LIABILITIES ($42.16)
VANGUARD TARGET 2020 4,277,822.427 $191,259,933.30 $56.93 $243,536,430.78
LARGE CAP STOCK FUND
INTEREST IN CCT $1,836,760,150.52
OTHER RECEIVABLES $1,129,179.73
"""
P2 = HEAD.format(n=2) + """BENEFIT CLAIMS PAYABLE ($1,129,179.55)
SMALL CAP INDEX
INTEREST IN CCT $774,602,456.45
OPERATING PAYABLES ($15,429.94)
SP 500 INDEX PL CL F 0.000 $0.00 $325.09 $0.00
SP 500 INDEX PL CL G 11,782,397.239 $3,748,068,089.97 $325.10 $3,830,457,342.40
"""
P3 = HEAD.format(n=3) + """OUTSTANDING LOAN BALANCE $352,450,319.52
----------------------
NET ASSETS 12/31/2025: $7,132,004,583.62
` =============
Plans Participating In Master Trust: 12458 28024 28050
"""


class _Page:
    def __init__(self, text):
        self._t = text

    def extract_text(self):
        return self._t


def _parse(monkeypatch, texts):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page(t) for t in texts]})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "fidelity_net_trust",
                                      "326317945-001")


def test_pools_net_into_one_row_typed_from_registry(monkeypatch):
    r = _parse(monkeypatch, [P1, P2, P3])
    rows = [(x["investment_description"], x["asset_type"], round(float(x["current_value"]), 2))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("BROKERAGELINK", "Self-Directed Brokerage Account", 94213313.71),
        ("VANGUARD TARGET 2020", "Common/Collective Trust Fund", 243536430.78),   # year kept in the name
        ("LARGE CAP STOCK FUND", "Separate Account", 1836760150.70),             # pool runs onto p.2
        ("SMALL CAP INDEX", "Mutual Fund", 774587026.51),
        ("SP 500 INDEX PL CL F", "Mutual Fund", 0.0),
        ("SP 500 INDEX PL CL G", "Mutual Fund", 3830457342.40),
    ]
    assert r["grand_total"] == [None, 7132004583.62]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_grand_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1, P2, P3.replace("$7,132,004,583.62", "$7,133,004,583.62")])
    assert r["grand_reconciled"] is False and not sp.is_trustworthy(r)


def test_pages_from_title_to_net_assets(monkeypatch):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page("Form 5500"), _Page(P1), _Page(P2), _Page(P3), _Page("Form 5500")]})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)
    opts = sp.PLAN_PARSERS["326317945-001"]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3, 4]
