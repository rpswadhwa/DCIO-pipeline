"""(2026-12-12) Carpenters Pension Trust Fund for Northern California (heading_label_subtotals):
listed section headings, type labels cut from names, wrapped names, one-row sections without a
subtotal, split digits, bare "$ <cost> $ <value>" grand total."""
import pdfplumber
import src.schedule_4i_text_parser as sp

PID = "946050970-001"
HEAD = """Carpenters Pension Trust Fund for Northern California
Schedule H, Line 4i – Schedule of Assets Held at End of Year
August 31, 2025
EIN: 94-6050970 Plan No. 001
(a) (b) (c) (d) (e)
Description of investment
including maturity date,
Identity of Issuer, Borrower, rate of interest, collateral, Current
Lessor, or Similar Party par or maturity value Cost Value
"""
P1 = HEAD + """Mutual Funds
Pimco Income Fund-Ins Mutual Funds $ 2 38,811,905 $ 2 48,964,053
Other - Real Estate Investment Funds
Madison Core Property Fund Other - Real Estate Investment Funds 139,632,794 241,576,025
U.S. Real Estate Investment Fund, LLC Other - Real Estate Investment Funds 189,797,319 191,208,555
329,430,113 432,784,580
22
"""
P2 = HEAD + """Limited Partnerships/Joint Ventures
Blackstone Infrastucture Partners - V Feeder
LP Limited Partnership 250,000,000 272,460,303
Hamilton Lane Secondary Fund IV LP Limited Partnership - 5 ,888,936
250,000,000 278,349,239
$ 8 18,242,018 $ 9 60,097,872
23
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
    o = sp.PLAN_PARSERS[PID]
    pages = sp.find_schedule_4i_pages("x.pdf", o["start_heading"], o["layout"])
    return pages, sp.parse_schedule_4i_pages("x.pdf", pages, o["layout"], plan_id=PID)


def test_ties_and_types(monkeypatch):
    pages, r = _run(monkeypatch, [P1, P2, "Section 3: Certificate of Actuarial Valuation\n"])
    assert pages == [1, 2]
    assert sp.is_trustworthy(r) and r["grand_reconciled"] is True
    rows = {x["issuer_name"]: x for p in r["pages"] for x in p["mapped_rows"]}
    assert rows["Pimco Income Fund-Ins"]["asset_type"] == "Mutual Fund"
    assert rows["Madison Core Property Fund"]["asset_type"] == "Real Estate"
    lp = rows["Blackstone Infrastucture Partners - V Feeder LP"]
    assert lp["asset_type"] == "Partnership Interest" and float(lp["current_value"]) == 272_460_303
    assert float(rows["Hamilton Lane Secondary Fund IV LP"]["current_value"]) == 5_888_936


def test_dropped_row_fails(monkeypatch):
    p2 = P2.replace("Hamilton Lane Secondary Fund IV LP Limited Partnership - 5 ,888,936\n", "")
    _, r = _run(monkeypatch, [P1, p2])
    assert not sp.is_trustworthy(r)
