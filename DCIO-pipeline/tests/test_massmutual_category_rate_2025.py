"""(2026-12-12) MassMutual Pension Plan 2025 (category_rate_totals): value-only rows
(Fidelity omnibus cash, Treasury futures) parse with cost 0; the 2024 PE cost errata
applies only when a section does not tie without it; the 2025 PE value errata covers
the printed $7,114.91 (rows printing cents)."""
import pdfplumber
import src.schedule_4i_text_parser as sp

PID = "041590850-001"
HDR = "MassMutual Pension Plan\n(a) lessor or similar party or maturity value (d) Cost (e) Current Value\n"


class _Pdf:
    def __init__(self, n):
        self.pages = [object()] * n

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _run(monkeypatch, text):
    monkeypatch.setattr(pdfplumber, "open", lambda *_a, **_k: _Pdf(1))
    monkeypatch.setattr(sp, "_upright_text", lambda *_a, **_k: text)
    return sp.parse_schedule_4i_pages("x.pdf", [1], "category_rate_totals", plan_id=PID)


BODY = (HDR +
        "FIDELITY OMNIBUS ACCOUNT Cash and short-term investments 9,790,532\n"
        "STATE STREET STIF Cash and short-term investments 100 100\n"
        "TOTAL Cash and short-term investments 100 9,790,632\n"
        "WARBURG PINCUS PE XI INTL Limited Partnerships - Private Equity/Venture Capital 67,583 1,069.03\n"
        "LINSALATA CAPITAL PARTNERS VI Limited Partnerships - Private Equity/Venture Capital 25,883 1,000,000\n"
        "TOTAL Limited Partnership - Private Equity/Venture Capital 93,466 1,000,000\n"
        "US LONG BOND(CBT) MAR26 XCBT 20260320 Other (790,688)\n"
        "US 10YR NOTE (CBT)MAR26 XCBT 20260320 Other 95,618\n"
        "TOTAL Other - (695,070)\n"
        "TOTAL INVESTMENTS 93,566 10,095,562\n")


def test_value_only_rows_and_errata_tie(monkeypatch):
    # PE rows exceed the subtotal by 1,069.03: use a matching errata for the fixture.
    monkeypatch.setitem(sp.PLAN_PARSERS[PID], "subtotal_value_errata",
                        {"Limited Partnership - Private Equity/Venture Capital": -1069.03})
    r = _run(monkeypatch, BODY)
    assert not r["unparsed"]
    assert sp.is_trustworthy(r) and r["grand_reconciled"] is True
    rows = [x for p in r["pages"] for x in p["mapped_rows"]]
    fut = [x for x in rows if x["investment_description"].startswith("US LONG BOND")][0]
    assert float(fut["current_value"]) == -790688 and float(fut["cost"] or 0) == 0
    # 2025 prints Linsalata's cost: the 2024 cost errata is not applied.
    pe = [s for s in r["sections"] if s["heading"].startswith("Limited")][0]
    assert pe["cost_diff"] == 0


def test_value_gap_without_errata_fails(monkeypatch):
    monkeypatch.setitem(sp.PLAN_PARSERS[PID], "subtotal_value_errata", {})
    assert not sp.is_trustworthy(_run(monkeypatch, BODY))
