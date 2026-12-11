"""(2026-12-11) nt_held_regions total_aliases: Ford Trust Fund Hedge Funds heads "Non-Interest
Bearing Cash - USD" but totals it "Total Interest-Bearing Cash - USD"; without the plan-scoped
alias the category never closed and every later heading was read as a sub-group."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

PID = "367324188-110"
HEAD = """Assets held for Investment Purposes
Security Description / Asset ID Shares/Par Value Historical Cost Current Value
"""
P1 = HEAD + """Non-Interest Bearing Cash - USD
U.S. DOLLAR 100.00 100.00 100.00
Total - all currencies 100.00 100.00
Total Interest-Bearing Cash - USD 100.00 100.00
Interest-Bearing Cash - USD
STIF ACCOUNT 50.00 50.00 50.00
Total - all currencies 50.00 50.00
Total Interest-Bearing Cash - USD 50.00 50.00
Partnership/Joint Venture Interests
Cayman Islands - USD
ALPHA FUND LP 1.00 1,000.00 2,000.00
Total Cayman Islands - USD 1,000.00 2,000.00
Total Partnership/Joint Venture Interests 1,000.00 2,000.00
Total 1,150.00 2,150.00
"""


class _Page:
    chars = []

    def __init__(self, text):
        self._t = text


def _parse(monkeypatch, texts, pid=PID):
    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": [_Page(t) for t in texts]})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)
    monkeypatch.setattr(sp, "_nhr_text", lambda page: page._t)
    return sp.parse_schedule_4i_pages("x/ACK.pdf", list(range(1, len(texts) + 1)), "nt_held_regions", pid)


def test_alias_closes_misnamed_cash_category(monkeypatch):
    r = _parse(monkeypatch, [P1])
    assert [(s["heading"], s["reconciled"]) for s in r["sections"]] == [
        ("Non-Interest Bearing Cash - USD", True),
        ("Interest-Bearing Cash - USD", True),
        ("Partnership/Joint Venture Interests", True),
    ]
    jv = [x for p in r["pages"] for x in p["mapped_rows"] if x["asset_type"] == "Partnership Interest"]
    assert len(jv) == 1 and float(jv[0]["current_value"]) == 2000.0
    assert sp.is_trustworthy(r) and not r["unparsed"]


def test_without_alias_not_trusted(monkeypatch):
    monkeypatch.setitem(sp.PLAN_PARSERS, PID, {k: v for k, v in sp.PLAN_PARSERS[PID].items()
                                               if k != "total_aliases"})
    assert not sp.is_trustworthy(_parse(monkeypatch, [P1]))
