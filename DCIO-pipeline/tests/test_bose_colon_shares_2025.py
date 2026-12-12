"""(2026-12-12) Bose Retirement Plan 2025 (colon_shares_bare_value): split digits are
rejoined, a repeated category heading continues the category, bare value lines close it,
one-row categories need no total, and printed CITs under Partnerships go to the CIT type."""
import pdfplumber
import src.schedule_4i_text_parser as sp

PID = "042655386-001"
HEAD = """Employees' Retirement Plan of Bose Corporation
SCHEDULE H, LINE 4i - SCHEDULE OF ASSETS (HELD AT END OF YEAR)
(a) Lessor, or Similar Party Par or Maturity Value Cost Current Value
"""
P1 = HEAD + """Cash and Cash Equivalents:
Interest-bearing Cash $ 1,544,012 $ 1,575,418
Partnerships/Joint Ventures:
Meritech Capital Partners VII, L.P. 3,264,993 shares 2,500,000 3,264,993
Silchester International Value Equity Growth Trust 274,188 shares 35,410,557 67,846,157
18
"""
P2 = HEAD.replace("YEAR)", "YEAR) - CONTINUED") + """Partnerships/Joint Ventures:
Trive Capital Fund III LP 4 ,611,182 shares - 4,611,182
7 5,722,332
Total investments $ 39,454,569 $ 77,297,750
* Denotes a party-in-interest to the Plan as defined by ERISA.
19
"""


class _Page:
    def __init__(self, text):
        self._text = text

    def extract_text(self, **_):
        return self._text


class _Pdf:
    def __init__(self, texts):
        self.pages = [_Page(t) for t in texts]

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _run(monkeypatch, texts):
    monkeypatch.setattr(pdfplumber, "open", lambda *_a, **_k: _Pdf(texts))
    return sp.parse_schedule_4i_pages("x.pdf", [1, 2], "colon_shares_bare_value", plan_id=PID)


def test_ties_and_types(monkeypatch):
    r = _run(monkeypatch, [P1, P2])
    assert sp.is_trustworthy(r) and r["grand_reconciled"] is True
    rows = {x["issuer_name"]: x for p in r["pages"] for x in p["mapped_rows"]}
    assert len(rows) == 4
    assert rows["Trive Capital Fund III LP"]["units_or_shares"] == "4,611,182"
    assert rows["Meritech Capital Partners VII, L.P."]["asset_type"] == "Partnership Interest"
    assert rows["Silchester International Value Equity Growth Trust"]["asset_type"] == \
        "Common/Collective Trust Fund"
    assert [s["heading"] for s in r["sections"]] == ["Cash and Cash Equivalents", "Partnerships/Joint Ventures"]


def test_missing_row_fails(monkeypatch):
    r = _run(monkeypatch, [P1.replace("Meritech Capital Partners VII, L.P. 3,264,993 shares 2,500,000 3,264,993\n", ""),
                           P2])
    assert not sp.is_trustworthy(r)
