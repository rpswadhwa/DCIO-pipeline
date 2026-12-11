"""(2026-12-11) ALT_PRINTED_TYPE_PLANS: a listed plan's printed-type rows skip the name rules
(R01 total word, R06, R07) but keep the HELD / R02 / R03 dedupes (Medtronic Retirement Plan MT)."""
import re

from src.post_extract_validator import (ALT_JV_LONG_ONLY_REGEX, ALT_JV_TOTAL_REGEX, ALT_PRINTED_TYPE_PLANS,
                                        _alt_asset_type_pass_sql)


def _sql():
    return _alt_asset_type_pass_sql(
        "db", "src", "SELECT ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt FROM t",
        lambda c: c)


def test_medtronic_rows_would_fail_name_rules():
    assert ALT_PRINTED_TYPE_PLANS["410793183-008"] == ("partnership interest",)
    assert re.search(ALT_JV_TOTAL_REGEX, "oaktree emg mkts debt total return fd corp feeder cayman lp")
    assert re.search(ALT_JV_LONG_ONLY_REGEX, "medtronic ret rimrock high income fd shadow")


def test_printed_rows_route_after_dedupes():
    sql = _sql()
    assert "WHEN '410793183-008' THEN lower(trim(s.asset_type)) IN ('partnership interest')" in sql
    assert "WHEN NOT c.printed AND (" in sql
    # printed R08 sits after the dedupes and before the name rules
    held, r02, r03 = sql.index("THEN 'HELD'"), sql.index("THEN 'R02'"), sql.index("THEN 'R03'")
    printed, r06, r07 = sql.index("WHEN c.printed THEN 'R08'"), sql.index("THEN 'R06'"), sql.index("THEN 'R07'")
    assert held < r02 < r03 < printed < r06 < r07


def test_3m_partnership_section_routes_on_printed_type():
    # 3M ERIP 2025: 114 partnership rows = cert JV $2,165,986,859; A & Q Diversified Neutral Alpha
    # ($248.8M) and peers had been dropped by the name rules (2026-12-11).
    assert ALT_PRINTED_TYPE_PLANS["410417775-002"] == ("partnership interest",)
    assert "WHEN '410417775-002' THEN lower(trim(s.asset_type)) IN ('partnership interest')" in _sql()


def test_uc_health_alternative_section_routes_on_printed_type():
    # UC Health Retirement Plan 2025: "Alternative investments:" $163,293,773 = cert JV, incl.
    # LGIMA Long Duration US Credit Fund ($118.6M), a long-only name (2026-12-11).
    assert ALT_PRINTED_TYPE_PLANS["311435820-006"] == ("partnership interest",)
    assert "WHEN '311435820-006' THEN lower(trim(s.asset_type)) IN ('partnership interest')" in _sql()
