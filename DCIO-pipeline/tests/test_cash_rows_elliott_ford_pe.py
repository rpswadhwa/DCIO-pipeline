"""(2026-12-11) Plan-scoped cash rows that otherwise land untyped and get guessed into the
mutual fund table: Elliott's "Wells Fargo Bank" (printed under Cash, the contribution
account) and Ford Private Equity's "Other Receivables/Payables" and "Pending trade sales"
lines (Northern Trust untyped categories)."""
import re
import src.schedule_4i_text_parser as sp


def _first(pid, text):
    return next((label for p, label in sp.PLAN_PARSERS[pid]["row_asset_types"] if re.search(p, text, re.I)), "")


def test_elliott_wells_fargo_is_cash():
    for pid in ("853352943-001", "853352943-002"):
        assert _first(pid, "Wells Fargo Bank Contribution Account $ 16,290,670 $ 16,290,670") == "Cash"
        assert _first(pid, "* Wells Fargo Bank 1,370,000") == "Cash"
        assert _first(pid, "Elliott International Limited 153,148.4037 shares") == "Hedge Fund"


def test_ford_pe_receivables_payables_are_cash():
    pid = "367324188-108"
    for name in ("Other Payables: United States dollar", "Other Receivables: United States dollar",
                 "Pending trade sales: United States dollar"):
        assert _first(pid, name) == "Cash"
    assert _first(pid, "KKR North America Fund XIII") == ""
