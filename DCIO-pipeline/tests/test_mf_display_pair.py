"""(2026-12-29) display name per (filed name, issuer) pair - same key as the fee / performance match."""
from src import mf_mapping_enrichment as e


def test_pair_merge_keys_on_name_and_issuer():
    sql = e.pair_merge_sql("default", "plan_mf_history_v3", "default")
    assert "USING default.fund_display_name_pair p" in sql
    assert "upper(trim(m.raw_entity_name)) = p.k" in sql
    assert e.ISSUER_EXPR + " = p.iss" in sql
    assert "name_source = p.src" in sql


def test_pair_merge_scoped_to_acks():
    sql = e.pair_merge_sql("default", "plan_mf_history_v3", "default", e._ack_filter(["A1"]))
    assert ") AND m.ack_id IN ('A1') THEN UPDATE SET" in sql


def test_enrich_runs_pair_merge_after_name_merge(monkeypatch):
    calls = []
    monkeypatch.setattr(e, "_run_athena", lambda sql, *a: calls.append(sql))
    e.enrich_mf_classes(mf_db="default", mf_table="plan_mf_history_v3", mapping_db="default",
                        mapping_table="fund_intelligence_mapping_mf", workgroup="primary", s3_staging="")
    assert "fund_intelligence_mapping_mf" in calls[0] and "fund_display_name_pair" in calls[1]
    assert len(calls) == 4
