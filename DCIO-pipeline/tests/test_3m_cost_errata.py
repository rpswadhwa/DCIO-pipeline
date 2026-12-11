"""(2026-12-11) 3M Employee Retirement Income Plan 2025: the printed partnership cost
subtotal is $36,157,175 under its own rows and the grand cost leaves out the repo
cost; values foot. Cost is never loaded, so the plan carries a cost erratum and a
value-only grand check (checked against the real PDF: trusted, JV $2,165,986,859)."""
import src.schedule_4i_text_parser as sp


def test_3m_registry_cost_options():
    o = sp.PLAN_PARSERS["410417775-002"]
    assert o["layout"] == "typed_maturity_rate"
    assert o["subtotal_cost_errata"] == {"PARTNERSHIP/JOINT VENTURE INTEREST": -36157175.0}
    assert o["grand_cost_check"] is False
