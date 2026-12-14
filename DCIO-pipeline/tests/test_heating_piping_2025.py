"""(2026-12-14) Heating, Piping & Refrigeration Pension Fund 2025: one-page
label_cost_value schedule, scoped to plan 521058013-001 only."""
import re
import src.schedule_4i_text_parser as sp

OPTS = sp.PLAN_PARSERS["521058013-001"]


def test_registry_entry():
    assert OPTS["layout"] == "label_cost_value"
    assert [p for p, o in sp.PLAN_PARSERS.items() if o.get("layout") == "label_cost_value"] == ["521058013-001"]
    assert re.match(OPTS["start_heading"], "Heating, Piping & Refrigeration Pension Fund")
    assert sp._LCV_COLUMNS_RE.match("(b) Identity of issue (c) Description (d) Cost (e) Current value")


def test_jpmcb_override_only():
    pats = [re.compile(p, re.I) for p, _ in OPTS["row_type_overrides"]]
    assert any(p.search("JPMCB Special Situation Property Fund") for p in pats)
    assert not any(p.search("Blackrock") for p in pats)
