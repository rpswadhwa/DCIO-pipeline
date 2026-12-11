"""(2026-12-11) typed_column_totals row_asset_types: General Motors Hourly-Rate Employees Pension
Plan 2025, p.68. Untyped "Investment funds" rows the filer certified as mutual funds take the
registry's row type; other rows keep the category's (blank) type. Page trimmed from the real
print (amounts in thousands)."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

PAGE = """(a) (b) Identity of Issue, Borrow, or Similar Party (c) Type of Investment (d) Cost (e) Current Value
Investment funds
ALL WEATHER PORT CL B SERIE CX Investment Funds 181,945 285,227
CAMDEN SPREAD DIVERS LDI F LLC CAMDEN SPREAD DIVERS LDI F LLC Investment Funds 351,844 413,068
CC+L Q GLB EQUITY FUND CLS O Investment Funds 584,333 803,935
MAN FUNDS XI SPC B USD MAN AHL TARGETRISK Investment Funds 244,504 269,360
Total investment funds 1,362,626 1,771,590
Total directly held investments $ 1,362,626 $ 1,771,590
Page 34 of 42
"""
PID = "270383222-003"


class _Page:
    chars = []

    def __init__(self, text):
        self._t = text

    def extract_text(self, **_):
        return self._t


def test_certified_mf_rows_typed(monkeypatch):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page(PAGE)]})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)
    r = sp.parse_schedule_4i_pages("x/ACK.pdf", [1], "typed_column_totals", PID)
    rows = [(x["investment_description"][:20], x["asset_type"], x["asset_type_source"], float(x["current_value"]))
            for p in r["pages"] for x in p["mapped_rows"]]
    assert rows == [
        ("ALL WEATHER PORT CL ", "", "none", 285227000.0),
        ("CAMDEN SPREAD DIVERS", "Mutual Fund", "row", 413068000.0),
        ("CC+L Q GLB EQUITY FU", "Mutual Fund", "row", 803935000.0),
        ("MAN FUNDS XI SPC B U", "Mutual Fund", "row", 269360000.0),
    ]
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r)
