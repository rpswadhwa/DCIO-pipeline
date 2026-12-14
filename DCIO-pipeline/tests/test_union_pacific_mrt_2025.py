"""(2026-12-14) Union Pacific Corporation Master Retirement Trust 2025: State
Street's ERISA 5500 Position Appraisal (position_appraisal layout), scoped to
plan 367045728-018 only."""
import re
import src.schedule_4i_text_parser as sp

OPTS = sp.PLAN_PARSERS["367045728-018"]


def test_registry_entry():
    assert OPTS["layout"] == "position_appraisal"
    assert [p for p, o in sp.PLAN_PARSERS.items() if o.get("layout") == "position_appraisal"] == ["367045728-018"]
    assert re.match(OPTS["start_heading"], "Union Pacific Corporation Master Retirement Trust", re.I)
    assert OPTS["categories"]["PARTN./JOINT VENTURE INTERESTS"] == "Partnership Interest"
    assert OPTS["categories"]["COMMON/COLLECTIVE TRUSTS"] == "Common/Collective Trust Fund"


def test_lines():
    assert sp._PA_NUMS_RE.match("1,037,569.210 1,037,569.21 -135,864.36 0.00 135,864.36")
    assert sp._PA_SKIP_RE.match("UUPC UNION PACIFIC COMPOSITE PAGE: 147")
    assert sp._PA_SKIP_RE.match("------------------- ------------------- -------------------")
    assert not sp._PA_SKIP_RE.match("944WBZ000 RIALTO REF III DEBT LP USD")
    assert re.match(OPTS["fund_code_re"], "UUPL 6,617,731.980 6,617,731.98 7,648,382.53 7,840,874.15 192,491.62")


def test_rialto_override_only():
    pats = [re.compile(p, re.I) for p, _ in OPTS["row_type_overrides"]]
    assert any(p.search("944WBZ000 RIALTO REF III DEBT LP USD") for p in pats)
    assert not any(p.search("922KJU906 LONE STAR FUND VI (U.S.) L.P.") for p in pats)
