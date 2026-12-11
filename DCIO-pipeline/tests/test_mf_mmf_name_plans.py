"""(2026-12-11) MF_MMF_NAME_PLANS: a plan-registered money market fund typed "mutual fund" in
staging is skipped by the MF router (WashU Vanguard Treasury MoneyMkt Inv, $104.3M)."""
import re
import src.post_extract_validator as v


def test_registry_regex_matches_only_the_mmf():
    rx = v.MF_MMF_NAME_PLANS["430653611-001"]
    assert re.search(rx, "vanguard treasury moneymkt inv vanguard sponsored")
    assert not re.search(rx, "vanguard total bond market index adm")
    assert "\x08" not in rx


def test_predicate_is_plan_scoped(monkeypatch):
    sql = v._mf_mmf_plan_sql("default")
    assert "plan_id = '430653611-001'" in sql and "s.raw_entity_name" in sql
    monkeypatch.setattr(v, "MF_MMF_NAME_PLANS", {})
    assert v._mf_mmf_plan_sql("default") == "false"


def test_router_sql_skips_registered_mmf(monkeypatch):
    sent = []

    class _Athena:
        @staticmethod
        def start_query_execution(sql, **_):
            sent.append(sql)
            return "q"

        @staticmethod
        def wait_query(**_):
            return None

    import awswrangler as wr
    monkeypatch.setattr(wr, "athena", _Athena)
    v._route_mf_from_staging("default", "plan_holdings_staging", "plan_mf_history_v3", ["A1"])
    insert = sent[1]
    assert "FROM default.plan_holdings_staging s" in insert
    assert "AND NOT ((s.ack_id IN (SELECT ack_id FROM default.plan_asset_allocation WHERE plan_id = '430653611-001')" in insert
