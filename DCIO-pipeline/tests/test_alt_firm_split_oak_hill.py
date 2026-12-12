"""(2026-12-11) Oak Hill Advisors (OHA, T. Rowe Price) and Oak Hill Capital share the
"OAK HILL" core that every generic step folds together; FIRM_SPLITS keeps them apart."""
import src.alt_manager_fuzzy as fz
import src.alt_manager_llm as llm

OHA, OHC = "Oak Hill Advisors", "Oak Hill Capital"


def test_names_split_by_firm():
    cases = {
        "OAK HILL ADV OPP CREDIT MANDTE LIMITED PARTNERSHIP": OHA,
        "Oak Hill Strategic Credit Fund II (Offshore) L.P.": OHA,
        "OHA STRATEGIC CREDIT FUND II OFFSHORELP": OHA,
        "OHACREDITSOLUTIONSFUNDIILP Partnerships NA NA": OHA,
        "OHA TACTICAL INVESTMENT FUND, L.P.": OHA,
        "OHCP IV BC R, LP": OHC,
        "OAK HILL CAPITAL PARTNERS V LP": OHC,
        "OAKHILLCAPITALPARTNERSVILP Partnerships NA NA": OHC,
    }
    for name, firm in cases.items():
        assert fz.firm_split(name)[0] == firm, name
    assert fz.firm_split("OHANA EQUITY FUND II, L.P.") is None
    assert fz.firm_split("PYTHON AGGREGATOR HOLDINGS LP") is None


def test_matcher_split_beats_shared_core():
    aliases = [{"mapping_source": "alt_family", "k": "OAK HILL CAPITAL", "mgr": OHC, "provider_id": "C"},
               {"mapping_source": "alt_family", "k": "OAK HILL ADVISORS", "mgr": OHA, "provider_id": "C"}]
    m = fz.Matcher(aliases, {OHC: 50, OHA: 5})
    hit = m.match("OAK HILL ADV OPP CREDIT MANDTE LIMITED PARTNERSHIP")
    assert hit[0] == OHA and hit[1] == fz.FIRM_SPLITS[0][2] and hit[3] == fz.METHOD_SPLIT


def test_sql_update_per_split(monkeypatch):
    sqls = []
    monkeypatch.setattr(fz, "_exec", lambda sql, db: sqls.append(sql))
    fz.apply_firm_splits("default", "plan_alternatives_history", ["A1"])
    assert len(sqls) == 2 and all("regexp_like" in s and "ack_id IN ('A1')" in s and "t.ack_id" not in s and "_history t" not in s for s in sqls)
    assert f"matched_manager_name = '{OHA}'" in sqls[0]


def test_llm_spelling_key_would_fold_firms():
    # the reason the split exists: the LLM spelling key cannot tell the two apart
    assert llm._key(OHA) == llm._key(OHC)
