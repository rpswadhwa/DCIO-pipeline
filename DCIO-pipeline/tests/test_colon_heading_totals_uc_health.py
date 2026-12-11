"""(2026-12-11) colon_heading_totals, UC Health Retirement Plan 2025 (p.23): "*, **" row marks,
a "** Mutual funds:" heading, amounts split after the first digit ("1 18,583,406") and a bare
"Total investments" grand total. Lines trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

PAGE = """UC Health Retirement Plan
Schedule H, Line 4(i) - Schedule of Assets (Held at End of Year)
EIN #31-1435820 Plan #006
December 31, 2025
(b) Description of
Identity of Issuer, Borrower, Investment (d) (e)
(a) Lessor, or Similar Party Shares/Par Cost Current Value
Cash equivalents:
*, ** SS Inst Treas Plus MM Fund TPL 2 ,844,330 $ 2 ,848,846 $ 2 ,848,846
** Mutual funds:
GMO US Quality Equity Fund 2 02,997 5 ,070,967 1 0,123,722
Fidelity 500 Index Fund 6 5,630 1 0,262,007 1 5,601,607
Total mutual/exchange traded funds 1 5,332,974 2 5,725,329
Alternative investments:
LGIMA Long Duration US Credit Fund, LLC 9 6,520,000 9 6,520,000 1 18,583,406
HBK Multi-Strategy Offshore Fund 3 ,105 3 ,918,122 5 ,271,305
Total alternative investments 1 00,438,122 1 23,854,711
Total investments $ 1 18,619,942 $ 1 52,428,886
* Represents a party-in-interest
"""
PID = "311435820-006"


class _Page:
    def __init__(self, text):
        self._t = text
        self.chars = []

    def extract_text(self, **_):
        return self._t


def _open(monkeypatch, texts):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page(t) for t in texts]})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)
    monkeypatch.setattr(sp, "_drop_overlapping_spaces", lambda p: p)


def test_uc_health_rows_sections_and_grand(monkeypatch):
    _open(monkeypatch, [PAGE])
    r = sp.parse_schedule_4i_pages("x/ACK.pdf", [1], "colon_heading_totals", PID)
    rows = [(x["investment_description"], x["asset_type"], float(x["current_value"]), x["units_or_shares"])
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("SS Inst Treas Plus MM Fund TPL", "Cash", 2848846.0, "2844330"),
        ("GMO US Quality Equity Fund", "Mutual Fund", 10123722.0, "202997"),
        ("Fidelity 500 Index Fund", "Mutual Fund", 15601607.0, "65630"),
        ("LGIMA Long Duration US Credit Fund, LLC", "Partnership Interest", 118583406.0, "96520000"),
        ("HBK Multi-Strategy Offshore Fund", "Partnership Interest", 5271305.0, "3105"),
    ]
    assert [s["heading"] for s in r["sections"]] == ["Cash equivalents", "Mutual funds", "Alternative investments"]
    assert r["grand_total"] == [118619942.0, 152428886.0]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r)


def test_uc_health_pages_found(monkeypatch):
    _open(monkeypatch, ["UC Health Retirement Plan\nNotes", PAGE, "Schedule H, Line 4(j) - Reportable Transactions"])
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2]


def test_lead_digit_join_is_plan_only(monkeypatch):
    _open(monkeypatch, [PAGE])
    monkeypatch.setitem(sp.PLAN_PARSERS, PID, dict(sp.PLAN_PARSERS[PID], join_lead_digit=False))
    r = sp.parse_schedule_4i_pages("x/ACK.pdf", [1], "colon_heading_totals", PID)
    assert not sp.is_trustworthy(r)
