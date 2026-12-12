"""(2026-12-12) Enbridge Employees' Pension Plan 2025 (type_label_totals): the schedule is in
two parts ("Plan Assets", "401(h) Account Assets"), each closing on a "$"-less subtotal; the
grand total is their sum. Plan-specific options only (columns_re / section_totals / last_total)."""
import re
import src.schedule_4i_text_parser as sp

PID = "760697621-002"


def test_options_only_on_enbridge():
    users = {pid for pid, o in sp.PLAN_PARSERS.items()
             if o.get("layout") == "type_label_totals" and ("section_totals" in o or "last_total" in o)}
    assert users == {PID}


def test_last_total_matches_printed_line():
    o = sp.PLAN_PARSERS[PID]
    assert "\x08" not in o["last_total"]
    assert re.search(o["last_total"], "WESTLAKE CORP Corporate Bond Index Funds 7 7\n401(h) Account Assets 52,158 71,119", re.M)
    assert re.search(o["section_totals"], "Plan Assets 794,850 1,083,836")


def test_alt_labels():
    labels = dict(sp.PLAN_PARSERS[PID]["row_labels"]) if isinstance(sp.PLAN_PARSERS[PID]["row_labels"], dict) \
        else {p: l for p, l in sp.PLAN_PARSERS[PID]["row_labels"]}
    flat = " | ".join(f"{k}->{v}" for k, v in labels.items())
    assert "Real Estate" in flat and "Partnership Interest" in flat
