"""(2026-12-11) summary_exhibit_funds: IBM 401(k) prints a summary schedule whose "Expanded
Choice - Select Funds" line is a placeholder for Exhibit A (one row per mutual fund / CIT,
"<name> EQUITY — — <shares> <value>"), which ties to "Total : EXHIBIT A ...". Pages trimmed
from the real print. Also covers ALT_SKIP_NAME_PLANS (listed-REIT index SMAs are not alts)."""
import re
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

PID = "130871985-005"
HEAD = """(c) Description of investment
including maturity date, rate
(b) Identity of issue, borrower, of interest, collateral, par, or (e) Current
(a) lessor, or similar party maturity value (d) Cost value
(n/a)
"""
P1 = """IBM 401(k) PLAN
Schedule H, line 4i - Schedule of Assets (Held at End of Year)
AT DECEMBER 31, 2025
""" + HEAD + """IBM Stock Fund
* International Business Machines
Corporation - Managed by Independent
Fiduciary - State Street Global Advisors IBM Common Stock 5,313,300 shares $ 1,573,852,593
Mutual and Commingled Funds
Administered by Fidelity Expanded Choice - Select Funds (refer to
Exhibit A - investments) 49,029,369
Vanguard Emerging Markets Stock Index
Fund Vanguard Emerging Markets Stock Index
Fund Institutional Plus Shares 143,746,114
Commingled and Other Funds
Vanguard Institutional 500 Index Trust Large Company Index 9,735,162,499
Separately-Managed Funds
Managed by State Street Global Advisors Real Estate Investment Trust (refer to
Exhibit F - investments) 911,644,985
* Party-In-Interest
20
"""
P2 = """EXHIBIT A - Expanded Choice - Select Funds
(Administered by Fidelity)
IBM 401(K) PLAN AT DECEMBER 31, 2025
Schedule H, line 4i-Schedule of Assets (Held At End of Year)
(b) Identity of issue,
(c) Description of investment including maturity date, rate of interest, collateral, par, (e) Current
borrower,
(a) lessor, or similar party or maturity value (d) Cost value
(n/a)
Maturity Interest Shares/
Date Rate Par Value
CAPITAL GROUP
EMPLOYEE BENEF EQUITY — — 2,186,396 $ 47,029,369
25
"""
P3 = """VANGUARD
WINDSOR FUND EQUITY — — 38,108 1,000,000
RESERVES FEDERAL EQUITY — — 1,000,000 1,000,000
Total : EXHIBIT A - Expanded Choice - Select Funds $ 49,029,369
n / a - Cost is not applicable
26
"""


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
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "summary_exhibit_funds", PID)


def test_summary_and_exhibit_rows_typed(monkeypatch):
    r = _parse(monkeypatch, [P1, P2, P3])
    rows = [(x["issuer_name"], x["asset_type"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("International Business Machines Corporation - Managed by Independent Fiduciary - "
         "State Street Global Advisors IBM Common Stock", "Employer Stock", 1573852593.0),
        ("Vanguard Emerging Markets Stock Index Fund Vanguard Emerging Markets Stock Index "
         "Fund Institutional Plus Shares", "Mutual Fund", 143746114.0),
        ("Vanguard Institutional 500 Index Trust Large Company Index", "Common/Collective Trust Fund", 9735162499.0),
        ("Managed by State Street Global Advisors Real Estate Investment Trust (refer to "
         "Exhibit F - investments)", "Separate Account", 911644985.0),
        ("CAPITAL GROUP EMPLOYEE BENEF", "Common/Collective Trust Fund", 47029369.0),
        ("VANGUARD WINDSOR FUND", "Mutual Fund", 1000000.0),
        ("RESERVES FEDERAL", "Money Market Fund", 1000000.0),
    ]
    assert r["sections"][1]["reconciled"] is True
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_exhibit_total_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1, P2, P3.replace("Funds $ 49,029,369", "Funds $ 49,029,999")])
    assert not sp.is_trustworthy(r)


def test_pages_from_start_heading_to_exhibit_total(monkeypatch):
    _open(monkeypatch, ["IBM 401(k) PLAN\nNotes to financial statements", P1, P2, P3,
                        "EXHIBIT B - Total International Stock Market Index\n(n/a)\nX EQUITY — — 1 1"])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3, 4]


def test_alt_skip_names_plan_scoped(monkeypatch):
    import src.post_extract_validator as v
    rx = v.ALT_SKIP_NAME_PLANS[PID]
    assert re.search(rx, "managed by state street global advisors real estate investment trust (refer to exhibit f - investments)")
    assert re.search(rx, "managed by state street global advisors international real estate index (refer to exhibit k – investments)")
    assert not re.search(rx, "fidelity real estate income fu")
    assert "\x08" not in rx
    sql = v._alt_skip_name_sql("default")
    assert f"plan_id = '{PID}'" in sql and "s.raw_entity_name" in sql
    monkeypatch.setattr(v, "ALT_SKIP_NAME_PLANS", {})
    assert v._alt_skip_name_sql("default") == "false"
