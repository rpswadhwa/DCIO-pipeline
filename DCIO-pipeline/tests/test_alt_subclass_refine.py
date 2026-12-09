import pandas as pd

from src import alt_subclass_refine as m


def test_name_rules_order_and_strip():
    assert m.name_subclass("ABC Real Estate Debt Fund II")[0] == "Real Estate"
    assert m.name_subclass("XYZ Infrastructure Credit LP")[0] == "Infrastructure"
    assert m.name_subclass("Direct Lending Fund III")[0] == "Private Credit"
    assert m.name_subclass("Global Macro Fund Ltd")[0] == "Hedge Fund"
    assert m.name_subclass("Buyout Partners IX")[0] == "Private Equity"
    # "joint venture" alone must not read as venture capital
    assert m.name_subclass("Acme Joint Venture")[0] is None
    assert m.name_subclass("Acme Joint Ventures LLC")[0] is None
    # word boundaries: "loans" yes, "Sloane" no
    assert m.name_subclass("Bank Loans Fund")[0] == "Private Credit"
    assert m.name_subclass("Sloane Partners LP")[0] is None


def test_name_falls_back_to_sponsor():
    assert m.name_subclass("Fund IV LP", "Acme Realty Advisors")[0] == "Real Estate"
    assert m.name_subclass(None, None) == (None, None)


def test_manager_map_thresholds():
    agg = pd.DataFrame([
        ("A", "Hedge Fund", 90.0, 3), ("A", "Private Equity", 10.0, 1),   # 90%, 4 rows -> yes
        ("B", "Real Estate", 70.0, 5), ("B", "Private Credit", 30.0, 5),  # 70% -> no
        ("C", "Infrastructure", 100.0, 2),                               # 2 rows -> no
    ], columns=["mgr", "sub", "amt", "n"])
    mm = m.manager_map(agg)
    assert set(mm) == {"A"} and mm["A"][0] == "Hedge Fund"
    assert m.manager_map(pd.DataFrame(columns=["mgr", "sub", "amt", "n"])) == {}


def _cand(rows):
    return pd.DataFrame(rows, columns=["ack_id", "raw_entity_name", "raw_sponsor_name", "mgr",
                                       "asset_sub_class", "from_sub", "to_sub"])


def test_plan_changes_tiers_and_revert():
    mm = {"M1": ("Hedge Fund", 0.95, 10)}
    llm = {m.name_key("Mystery Fund VII"): ("Private Equity", "known PE family")}
    cand = _cand([
        ("1", "Core Property Fund", None, "M1", m.GENERIC, None, None),         # name beats manager
        ("1", "Fund Alpha", None, "M1", m.GENERIC, None, None),                 # manager
        ("1", "Mystery  fund VII", None, None, m.GENERIC, None, None),          # llm (name_key normalises)
        ("1", "Nothing Here LP", None, "M9", m.GENERIC, None, None),            # stays
        ("2", "Old Fund", None, "GONE", "Hedge Fund", m.GENERIC, "Hedge Fund"),  # applied before, evidence gone -> revert
        ("2", "Fund Alpha", None, "M1", "Hedge Fund", m.GENERIC, "Hedge Fund"),  # applied, still right -> no change
        ("3", "Hand Fixed", None, "M1", "Real Estate", m.GENERIC, "Hedge Fund"), # changed by someone else -> skip
    ])
    ch, sk = m.plan_changes(cand, mm, llm)
    got = {(cand.loc[c["idx"], "ack_id"], cand.loc[c["idx"], "raw_entity_name"]): (c["new"], c["source"]) for c in ch}
    assert got == {
        ("1", "Core Property Fund"): ("Real Estate", "name"),
        ("1", "Fund Alpha"): ("Hedge Fund", "manager"),
        ("1", "Mystery  fund VII"): ("Private Equity", "llm"),
        ("2", "Old Fund"): (m.GENERIC, "revert"),
    }
    assert [cand.loc[i, "raw_entity_name"] for i, _ in sk] == ["Hand Fixed"]


def test_llm_status():
    assert m.llm_status({"sub_class": "Real Estate", "confidence": "HIGH"}) == "ACCEPTED"
    assert m.llm_status({"sub_class": "Real Estate", "confidence": "medium"}) == "REVIEW"
    assert m.llm_status({"sub_class": "Unknown", "confidence": "HIGH"}) == "UNKNOWN"
    assert m.llm_status({"sub_class": "Venture", "confidence": "HIGH"}) == "UNKNOWN"


def test_env_skip(monkeypatch):
    monkeypatch.setenv("ALT_SUBCLASS_REFINE", "0")
    assert m.run(["x"], apply=True) is None


def test_word_fixes_20261205():
    assert m.name_subclass("Adams Street Partners SPC IIIA2 LP")[0] is None
    assert m.name_subclass("SPC Partners VI LP")[0] is None
    assert m.name_subclass("AQ Select SPC")[0] == "Hedge Fund"
    assert m.name_subclass("WCM Focused Global Growth Fund LP")[0] is None
    assert m.name_subclass("LGIMA Long Duration US Credit Fund LLC")[0] is None
    assert m.name_subclass("Spark Capital Growth Partners")[0] == "Private Equity"


def test_manager_gate_needs_ai_agreement():
    raw = {"TA": ("Private Credit", 0.9, 5), "Elliott": ("Hedge Fund", 0.95, 9), "X": ("Real Estate", 1.0, 3)}
    ai = {"TA": "Private Equity", "Elliott": "Hedge Fund"}
    assert m.gate_manager_map(raw, ai) == {"Elliott": ("Hedge Fund", 0.95, 9)}
    assert m.gate_manager_map(raw, {}) == {}
