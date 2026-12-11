"""(2026-12-11) jpm_held for Entergy Corporation Retirement Plans Master Trust 2025: the FD491 pages are
drawn rotated, so the registry's upright_text reads them through _upright_text. In REGISTERED
INVESTMENT COMPANIES the Fidelity Government Portfolio is a money market fund and MetLife SA 377 a
separate account (registry row_asset_types). Pages trimmed from the real print."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

HEAD = """FD491 PAGE 116
SCHEDULE H (FORM 5500 - 4I-1) ENTERGY CORPORATION RETIREMENT PLANS MASTER TRUST C 47401
SCHEDULE OF ASSETS HELD FOR
INVESTMENT PURPOSES AT END OF YEAR BASE CURRENCY: USD AS OF DECEMBER 31,2025
IDENTITY OF ISSUE, BORROWER, LESSOR DESCRIPTION OF INVESTMENT COST CURRENT VALUE
SHARES / PAR
"""
P1 = HEAD + """NONINTEREST-BEARING CASH
------------------------
------------------------
USD U.S. DOLLAR 112,255 112,255
112,254.710
TOTAL NONINTEREST-BEARING CASH 112,255 112,255
----------------- -----------------
----------------- -----------------
GENERAL INVESTMENTS
-------------------
-------------------
INTEREST-BEARING CASH (INCLUDING MM ACCTS & CD)
-----------------------------------------------
EXCWFSUSD EXCESS CASH WELLS FARGO USD 2,745,209 2,745,209
2,745,209.200
TOTAL INTEREST-BEARING CASH (INCLUDING MM ACCTS & CD) 2,745,209 2,745,209
JPMorgan Investor Services
"""
P2 = HEAD + """VALUE OF INTEREST IN REGISTERED INVESTMENT COMPANIES
----------------------------------------------------
31607A703 FIDELITY GOVERNMENT PORTFOLIO - INST SHA MONTHLY VARIABLE 12/31/2049 27,904,572 27,904,572
27,904,571.790
AAD9929Y8 METLIFE SEPARATE ACCT NO. 377 ACCESS TO - SA 377 2,408,412 2,920,844
13,916.070
72201P878 PIMCO FDS LONG DUR CP BD 1,520,242,727 1,500,354,767
157,766,011.210
72201P613 PIMCO FDS STRM FLT OPEN-END FUND 15,140,275 15,140,275
1,511,458.050
TOTAL VALUE OF INTEREST IN REGISTERED INVESTMENT COMPANIES 1,565,695,986 1,546,320,458
================= =================
TOTAL GENERAL INVESTMENTS 1,568,441,195 1,549,065,667
----------------- -----------------
JPMorgan Investor Services
"""
PID = "113567859-001"


class _Page:
    chars = []  # no rotated characters: _upright_text falls back to extract_text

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
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "jpm_held", PID)


def test_ric_rows_typed_by_registry(monkeypatch):
    r = _parse(monkeypatch, [P1, P2])
    ric = [(x["investment_description"], x["asset_type"], float(x["current_value"]))
           for p in r["pages"] for x in p["mapped_rows"]
           if x["section_heading"] == "VALUE OF INTEREST IN REGISTERED INVESTMENT COMPANIES"]
    assert ric == [
        ("FIDELITY GOVERNMENT PORTFOLIO - INST SHA MONTHLY VARIABLE 12/31/2049", "Money Market Fund", 27904572.0),
        ("METLIFE SEPARATE ACCT NO. 377 ACCESS TO - SA 377", "Separate Account", 2920844.0),
        ("PIMCO FDS LONG DUR CP BD", "Mutual Fund", 1500354767.0),
        ("PIMCO FDS STRM FLT OPEN-END FUND", "Mutual Fund", 15140275.0),
    ]
    assert r["grand_total"][-1] == 1549065667.0
    assert r["grand_reconciled"] is True and sp.is_trustworthy(r) and not r["unparsed"]


def test_ric_mismatch_is_not_trusted(monkeypatch):
    r = _parse(monkeypatch, [P1, P2.replace("1,565,695,986 1,546,320,458", "1,565,695,986 1,546,321,458")])
    assert not sp.is_trustworthy(r)
