"""provider_id for alternatives rows that carry a manager label but no id (2026-12-09).

stamp_family_ids (src.alt_manager_fuzzy) fills provider_id only through an approved ALT:<label> alt_family
alias. Labels that arrive from the Gemini cache, a reviewer, or an override have no alias yet, so their rows
stay blank (1,610 lines / $20.0B on 2026-12-09). This step adds the missing aliases:

  EXACT  the label resolves in default.v_manager_name_resolution by EXACT key (case / punctuation only):
         alias added automatically (rule-confirmed, same match the provider_master backfill trusts).
  KEY    resolves only by suffix-stripped KEY ("Lansdowne Partners" -> LANSDOWNE). Wrong-firm folds happen
         here (Black Creek Group -> Black Creek Investment Management), so a KEY alias is added only when the
         label is listed in --approved-key (CSV: mgr, decision=ACCEPT). Others go to the review file.
  NEW    no record on file: review file only. Creating a provider_master record splits a firm when the label
         is a variant of an existing one (JPMorgan Chase & Co., Wellington Trust Company), so it needs a person.

Labels on default.manager_exclusion (listed companies / REITs) are never aliased. Inserts only; nothing is
deleted. Aliases carry notes 'review=alt_alias_backfill_<date> via=EXACT|KEY'. Then stamp_family_ids runs.

Usage:
  python3.11 -m src.alt_manager_alias_backfill                       # dry run + review file
  python3.11 -m src.alt_manager_alias_backfill --apply [--approved-key config/alt_manager_review/key_alias_20261209.csv]
"""
import argparse, os, sys
from datetime import date

import pandas as pd

from src.alt_manager_fuzzy import _exec, _q, _read, stamp_family_ids

DB = os.getenv("GLUE_DB", "default")
TARGET = "plan_alternatives_history"
SUFFIX = ("( GROUP| INVESTMENTS| INVESTMENT MANAGEMENT| INVESTMENT| ASSET MANAGEMENT| MANAGEMENT| CAPITAL MANAGEMENT|"
          " CAPITAL| ADVISORS| ADVISORY| PARTNERS| LLC| LLP| INC| CO| COMPANY| CORP| CORPORATION| NA| N A| LP| L P|"
          " LTD| LIMITED)+$")


def gap(db):
    return _read(rf"""
        WITH m AS (
          SELECT trim(matched_manager_name) AS mgr, count(*) AS n, sum(CAST(plan_investment_amt AS double)) AS amt
          FROM {db}.{TARGET}
          WHERE trim(coalesce(matched_manager_name, '')) <> ''
            AND (provider_id IS NULL OR trim(CAST(provider_id AS varchar)) = '')
          GROUP BY 1),
        k AS (
          SELECT m.*, trim(regexp_replace(upper(mgr), '[^A-Z0-9]+', ' ')) AS akey,
                 trim(regexp_replace(regexp_replace(upper(mgr), '[.,]', ''), '\s+', ' ')) AS exact_key,
                 trim(regexp_replace(regexp_replace(regexp_replace(upper(mgr), '[.,]', ''), '^THE ', ''), '{SUFFIX}', '')) AS name_key
          FROM m)
        SELECT k.mgr, k.n, k.amt, k.akey,
               rx.manager_id AS ex_id, rx.manager_name AS ex_name, rk.manager_id AS key_id, rk.manager_name AS key_name,
               EXISTS (SELECT 1 FROM {db}.manager_exclusion e
                       WHERE starts_with(trim(regexp_replace(lower(k.mgr), '[^a-z0-9]+', ' ')) || ' ', e.name_key || ' ')) AS excluded,
               EXISTS (SELECT 1 FROM {db}.provider_mapping_final p WHERE p.mapping_key = 'ALT:' || k.akey) AS alias_exists
        FROM k
        LEFT JOIN {db}.v_manager_name_resolution rx ON rx.match_type = 'EXACT' AND rx.lookup_key = k.exact_key
        LEFT JOIN {db}.v_manager_name_resolution rk ON rk.match_type = 'KEY' AND rk.lookup_key = k.name_key""", db)


# (2026-12-09) A "manager" that says no manager was found is not a firm: 9 Long Short Equity Hedge Funds lines
# ($198M) carried "Not identifiable from supplied name" from a manual research round, and that text even had a
# provider_master record, so EXACT would have aliased it. Such labels are cleared (logged), never aliased.
JUNK_LABEL_REGEX = r"^(?:not identifiable|unknown|not disclosed|undisclosed|not available|n/?a|none|various)\b"


def clear_junk_labels(db, apply):
    cond = f"regexp_like(lower(trim(coalesce(matched_manager_name, ''))), '{JUNK_LABEL_REGEX}')"
    found = [(t, _read(f"SELECT * FROM {db}.{t} WHERE {cond}", db)) for t in (TARGET, "alt_manual_research_overrides")]
    for t, d in found:
        if len(d):
            print(f"[alt_alias_backfill] junk manager labels in {t}: {len(d)} rows "
                  f"{sorted(d.matched_manager_name.unique())}")
    if not apply or not any(len(d) for _, d in found):
        return
    import json, uuid
    from datetime import datetime, timezone
    run_id, run_at = uuid.uuid4().hex[:12], datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    for t, d in found:
        if not len(d):
            continue
        vals = [f"({_q(run_id)}, TIMESTAMP {_q(run_at)}, 'junk_manager_label_clear', {_q(t)}, {_q(r['ack_id'])}, NULL, "
                f"{_q(r['raw_entity_name'])}, {float(pd.to_numeric(r['plan_investment_amt'], errors='coerce') or 0)!r}, "
                f"'junk_label', 0, NULL, NULL, {_q(r['matched_manager_name'])}, "
                f"{_q(json.dumps({k: (None if pd.isna(v) else str(v)) for k, v in r.items()}))})"
                for _, r in d.iterrows()]
        _exec(f"INSERT INTO {db}.alt_holding_dedup_log VALUES " + ",\n".join(vals), db)
        cols = "matched_manager_name = NULL, manager_match_confidence = NULL, manager_match_method = NULL"
        if t == TARGET:
            cols += ", manager_parent_name = NULL, provider_id = NULL"
        _exec(f"UPDATE {db}.{t} SET {cols} WHERE {cond}", db)
    print(f"[alt_alias_backfill] junk labels cleared, logged run_id={run_id}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--approved-key", help="CSV mgr,decision: KEY matches a person checked (ACCEPT = add alias)")
    ap.add_argument("--review-out", default="data/outputs/alt_alias_review.csv")
    a = ap.parse_args()

    clear_junk_labels(DB, a.apply)
    d = gap(DB)
    d = d[~d.mgr.str.lower().str.strip().str.contains(JUNK_LABEL_REGEX, regex=True)]
    d["amt"] = pd.to_numeric(d.amt, errors="coerce").fillna(0)
    ok_key = set()
    if a.approved_key:
        r = pd.read_csv(a.approved_key)
        ok_key = set(r.loc[r.decision.str.upper().str.strip() == "ACCEPT", "mgr"].str.strip())
    d["via"] = "NEW"
    d.loc[d.key_id.notna(), "via"] = "KEY"
    d.loc[d.ex_id.notna(), "via"] = "EXACT"
    d.loc[d.excluded.astype(str).str.lower() == "true", "via"] = "EXCLUDED"
    d.loc[d.alias_exists.astype(str).str.lower() == "true", "via"] = "ALIAS_ON_FILE"
    d["pid"] = d.ex_id.where(d.via == "EXACT", d.key_id)
    d["pname"] = d.ex_name.where(d.via == "EXACT", d.key_name)
    add = d[(d.via == "EXACT") | ((d.via == "KEY") & d.mgr.isin(ok_key))].drop_duplicates("akey")

    s = d.groupby("via").agg(labels=("mgr", "size"), lines=("n", "sum"), usd_m=("amt", "sum"))
    s["usd_m"] = (s.usd_m / 1e6).round(1)
    print(f"[alt_alias_backfill] labels with no provider_id:\n{s.to_string()}")
    print(f"[alt_alias_backfill] aliases to add: {len(add)} (EXACT {int((add.via == 'EXACT').sum())}, "
          f"approved KEY {int((add.via == 'KEY').sum())}) covering {int(add.n.sum())} lines ${add.amt.sum() / 1e9:.2f}B")
    rev = d[~d.akey.isin(add.akey) & d.via.isin(["KEY", "NEW"])].sort_values("amt", ascending=False)
    os.makedirs(os.path.dirname(a.review_out) or ".", exist_ok=True)
    rev[["mgr", "via", "key_name", "n", "amt"]].assign(decision="").to_csv(a.review_out, index=False)
    print(f"[alt_alias_backfill] review list: {len(rev)} labels ${rev.amt.sum() / 1e9:.2f}B -> {a.review_out}")
    if not a.apply or add.empty:
        if not a.apply:
            print("[alt_alias_backfill] dry run -- pass --apply to write")
        return
    tag = f"review=alt_alias_backfill_{date.today():%Y-%m-%d}"
    vals = [f"('ALT:' || {_q(r.akey)}, {_q(r.mgr)}, {_q(r.pname)}, NULL, {_q(r.pid)}, 'approved', 'alt_family', 1.0, "
            f"{_q(f'alt_manager={r.mgr}; route_policy=label_only; {tag} via={r.via}')}, current_timestamp, current_timestamp)"
            for r in add.itertuples()]
    for i in range(0, len(vals), 200):
        _exec(f"INSERT INTO {DB}.provider_mapping_final (mapping_key, raw_provider_name, normalized_name, "
              "normalized_provider_ein, provider_id, mapping_status, mapping_source, confidence_score, notes, "
              "created_at, updated_at) VALUES " + ",\n".join(vals[i:i + 200]), DB)
    stamp_family_ids(DB, TARGET)
    left = gap(DB)
    left_amt = pd.to_numeric(left.amt, errors="coerce").fillna(0)
    print(f"[alt_alias_backfill] added {len(vals)} aliases; lines still without provider_id: "
          f"{int(pd.to_numeric(left.n).sum())} ${left_amt.sum() / 1e9:.2f}B")


if __name__ == "__main__":
    sys.exit(main())
