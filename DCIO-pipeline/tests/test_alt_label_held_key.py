"""Plan-specific label rows are held per sponsor, not per label (2026-12-10, UAW GM / MIT)."""
import re

from src.post_extract_validator import (ALT_JV_LABEL_REGEX, ALT_LABEL_SPONSOR_PLANS, ALT_PRINTED_TYPE_PLANS,
                                        ALT_SKIP_TYPES_PLANS, _alt_asset_type_pass_sql)


def _sql():
    return _alt_asset_type_pass_sql(
        "db", "src", "SELECT ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt FROM t",
        lambda c: c)


def test_registry_labels():
    assert re.search(ALT_LABEL_SPONSOR_PLANS["042103594-002"], "partn./joint venture interests")
    assert re.search(ALT_LABEL_SPONSOR_PLANS["900424876-504"], "partnership/joint venture interests")
    assert not re.search(ALT_LABEL_SPONSOR_PLANS["900424876-504"], "new mountain finance slf i")
    # generic label rule untouched: MIT's abbreviation is a label for MIT only
    assert not re.search(ALT_JV_LABEL_REGEX, "partn./joint venture interests")


def test_held_check_scoped_to_listed_plans():
    sql = _sql()
    assert "PARTITION BY u.ack_id, u.nkey) AS by_name" in sql
    listed = sorted(set(ALT_LABEL_SPONSOR_PLANS) | set(ALT_SKIP_TYPES_PLANS) | set(ALT_PRINTED_TYPE_PLANS))
    assert {"042103594-002", "900424876-504"} <= set(listed)
    assert "WHERE plan_id IN (" + ", ".join("'" + p + "'" for p in listed) + ")" in sql
    # a row outside the listed plans keys on its own name, as before
    assert "ELSE false END, false)" in sql
    assert sql.count("LEFT JOIN atr_label_plans lp") == 2


def test_uaw_skips_partnership_interest_rows_only():
    sql = _sql()
    assert ("WHEN '900424876-504' THEN lower(trim(s.asset_type)) IN ('partnership interest')") in sql
    assert "WHEN '042103594-002' THEN lower(trim(s.asset_type))" not in sql   # MIT keeps its LP rows
    assert "AND NOT coalesce(CASE lp.plan_id" in sql
