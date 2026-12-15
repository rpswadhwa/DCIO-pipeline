"""(2026-12-15) Kelley Drye & Warren LLP Retirement Savings Plan 2025 (upright_typed_value,
plan-only): tilted characters read upright; printed types win."""
import re
import src.schedule_4i_text_parser as sp

PID = "135335107-002"
OPTS = sp.PLAN_PARSERS[PID]


def test_plan_only_layout():
    assert [k for k, v in sp.PLAN_PARSERS.items() if v.get("layout") == "upright_typed_value"] == [PID]


def test_printed_types_and_grand():
    types = OPTS["printed_types"]
    assert types[0] == ("Money Market Mutual Fund", "Money Market Fund")  # before "Mutual Fund"
    assert dict(types)["CommonCollective Trust"] == "Common/Collective Trust Fund"
    assert re.match(OPTS["grand_re"], "Total Investments, at Fair Value $ 482,914,903").group(1) == "482,914,903"
    assert re.search(OPTS["start_heading"], "SCHEDULE H, LINE 4i – SCHEDULE OF ASSETS (HELD AT END OF YEAR)")
