"""Type the catch-all "Private Investments" alternatives (2026-12-05).

The asset_type pass (post_extract_validator.ALT_ROUTED_ASSET_TYPES) routes every line a filer types
as a partnership interest or joint venture to asset_sub_class 'Private Investments': we know it is a
private fund, not which kind. On 2026-12-05 that was $254B of $453B alternatives on counted filings
(91% LOW confidence), almost all real fund names, 79% with a matched manager, 91% in 200 filings.

This step gives those rows a specific sub-class when there is evidence, in this order:
  1. name   - the fund name (or sponsor name) carries a strategy word: real estate, infrastructure,
              credit/lending/debt, hedge/absolute return/macro, buyout/venture/secondaries ...
              (NAME_RULES, first match wins; "joint venture" is ignored).
  2. manager - (only when the AI's answer for the manager, default.alt_subclass_mgr_llm_lookup, agrees)
              at least MGR_MIN_SHARE of the manager's typed alternative dollars are one sub-class,
              over at least MGR_MIN_ROWS typed rows. Typed = one of SUB_TYPES and not set by this
              step, so the rule never feeds on its own output.
  3. llm    - an ACCEPTED answer in default.alt_subclass_llm_lookup for the fund name (filled by
              --llm-lookup; never called during a pipeline run).
Rows with no evidence stay 'Private Investments'. classification_method is NOT changed: the
re-route delete and the override loader match it exactly.

State: default.alt_subclass_refine_applied holds one row per changed holding (key, from/to
sub-class, source, evidence, run_id). The router rewrites these rows as 'Private Investments' on a
re-route; this step runs again inside src.dedup_alt_holdings (after every alternatives route) and
puts the type back. Every change is logged first to default.alt_holding_dedup_log
(pair 'subclass_refine', action 'subclass_set', row before the change in row_json).

Usage:
  python3.11 -m src.alt_subclass_refine --all                        # dry run, whole table
  python3.11 -m src.alt_subclass_refine --ack-ids A,B --apply
  python3.11 -m src.alt_subclass_refine --undo-run RUN_ID --apply
  python3.11 -m src.alt_subclass_refine --mgr-llm-lookup --csv mgr.csv [--apply]
  python3.11 -m src.alt_subclass_refine --llm-lookup --top-filings 200 --max 500 [--apply]
Set ALT_SUBCLASS_REFINE=0 to skip the step inside dedup_alt_holdings.
"""
import argparse
import json
import math
import os
import re
import sys
import time
import uuid
from datetime import datetime, timezone

import pandas as pd

DB = "default"
WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "primary")
S3_OUTPUT = os.environ.get("ATHENA_STAGING_S3", "s3://retirementinsights-silver/athena-results/dcio_staging/")
TARGET = "plan_alternatives_history"
APPLIED = "alt_subclass_refine_applied"
LLM_TABLE = "alt_subclass_llm_lookup"
MGR_LLM_TABLE = "alt_subclass_mgr_llm_lookup"
LOG_TABLE = "alt_holding_dedup_log"
PAIR = "subclass_refine"
GENERIC = "Private Investments"
SUB_TYPES = ("Private Equity", "Real Estate", "Hedge Fund", "Infrastructure", "Private Credit")
MGR_MIN_SHARE = 0.80
MGR_MIN_ROWS = 3
BATCH = 250
ACK_CHUNK = 300
DELETE_CHUNK = 25

# Order matters: "real estate debt" is Real Estate, "infrastructure debt" Infrastructure.
NAME_STRIP_REGEX = r"joint\s+ventures?"
NAME_RULES = [
    ("Real Estate", r"real\s+estate|\brealty\b|\bpropert(y|ies)\b|\breit\b|\bapartments?\b|\bhousing\b"),
    ("Infrastructure", r"infrastructure|\binfra\b|renewable|\butilities\b|midstream"),
    ("Private Credit", r"private\s+(credit|debt)|direct\s+lending|\blending\b|\bmezz|\bloans?\b|\bcredit\b|"
                       r"\bdebt\b|distress|special\s+situation|\bclo\b"),
    ("Hedge Fund", r"hedge|absolute\s+return|multi-?strat|\bmacro\b|long[\s/-]*short|(?<!partners )\bspc\b(?!\s+(partners|i+a?\d*)\b)|segregated\s+portfolio|"
                   r"arbitrage|event\s+driven|market\s+neutral|managed\s+futures"),
    ("Private Equity", r"private\s+equity|buyout|\blbo\b|venture|growth\s+(equity|partners)|secondar|"
                       r"co-?invest|fund\s+of\s+funds"),
]
# A name that matches NAME_BLOCK gets no type from its name (public-market style funds held as LPs).
NAME_BLOCK_REGEX = r"long\s+duration"
_RULES = [(s, re.compile(r)) for s, r in NAME_RULES]
_BLOCK = re.compile(NAME_BLOCK_REGEX)
_STRIP = re.compile(NAME_STRIP_REGEX)

LOG_DDL = f"""
CREATE TABLE IF NOT EXISTS {DB}.{LOG_TABLE} (
    run_id string, run_at timestamp, action string, table_name string, ack_id string,
    row_order string, raw_entity_name string, plan_investment_amt double, pair string,
    match_tier int, sch_d_code string, kept_table string, kept_name string, row_json string
)
LOCATION 's3://retirementinsights-silver/iceberg-warehouse/{LOG_TABLE}'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET', 'write_compression' = 'ZSTD')
"""
APPLIED_DDL = f"""
CREATE TABLE IF NOT EXISTS {DB}.{APPLIED} (
    ack_id string, raw_entity_name string, raw_sponsor_name string, from_sub_class string,
    to_sub_class string, source string, evidence string, run_id string, applied_at timestamp
)
LOCATION 's3://retirementinsights-silver/iceberg-warehouse/{APPLIED}'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET', 'write_compression' = 'ZSTD')
"""
LLM_DDL = f"""
CREATE TABLE IF NOT EXISTS {DB}.{LLM_TABLE} (
    name_key string, raw_entity_name string, manager string, sub_class string, confidence string,
    evidence string, status string, model string, looked_up_at timestamp
)
LOCATION 's3://retirementinsights-silver/iceberg-warehouse/{LLM_TABLE}'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET', 'write_compression' = 'ZSTD')
"""
MGR_LLM_DDL = f"""
CREATE TABLE IF NOT EXISTS {DB}.{MGR_LLM_TABLE} (
    manager string, sub_class string, confidence string, evidence string, status string,
    model string, looked_up_at timestamp
)
LOCATION 's3://retirementinsights-silver/iceberg-warehouse/{MGR_LLM_TABLE}'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET', 'write_compression' = 'ZSTD')
"""


def log(msg):
    print(f"[alt_subclass_refine] {msg}", flush=True)


# ---------------------------------------------------------------- pure logic (tested)

def name_key(name):
    if name is None or (not isinstance(name, str) and pd.isna(name)):
        return ""
    return " ".join(name.lower().split())


def name_subclass(*names):
    """First NAME_RULES match over the given names (entity, then sponsor); (sub_class, matched text) or (None, None)."""
    for nm in names:
        n = _STRIP.sub(" ", name_key(nm))
        if not n or _BLOCK.search(n):
            continue
        for sub, rx in _RULES:
            m = rx.search(n)
            if m:
                return sub, m.group(0)
    return None, None


def manager_map(agg):
    """agg: rows (mgr, sub, amt, n) of typed dollars per manager and sub-class.
    -> {mgr: (sub, share, rows)} where one sub-class holds >= MGR_MIN_SHARE over >= MGR_MIN_ROWS rows."""
    out = {}
    if agg is None or len(agg) == 0:
        return out
    for mgr, g in agg.groupby("mgr"):
        tot, rows = float(g.amt.sum()), int(g.n.sum())
        if tot <= 0 or rows < MGR_MIN_ROWS:
            continue
        top = g.sort_values("amt", ascending=False).iloc[0]
        share = float(top.amt) / tot
        if share >= MGR_MIN_SHARE:
            out[mgr] = (top["sub"], share, rows)
    return out


def gate_manager_map(mgr_map_, mgr_llm):
    """Keep a manager only when the AI's ACCEPTED answer for the manager names the same sub-class
    (2026-12-05: the 80% rule alone copied wrong existing labels, e.g. buyout firms typed Real Estate)."""
    return {m: v for m, v in mgr_map_.items() if mgr_llm.get(m) == v[0]}


def decide(entity, sponsor, mgr, mgr_map_, llm_map):
    """-> (sub_class, source, evidence); sub_class GENERIC when nothing qualifies."""
    sub, hit = name_subclass(entity, sponsor)
    if sub:
        return sub, "name", f"name has '{hit}'"
    if mgr and mgr in mgr_map_:
        s, share, rows = mgr_map_[mgr]
        return s, "manager", f"{share:.0%} of manager's typed dollars over {rows} rows; AI agrees"
    k = name_key(entity)
    if k in llm_map:
        s, ev = llm_map[k]
        return s, "llm", (ev or "")[:300]
    return GENERIC, None, None


def plan_changes(cand, mgr_map_, llm_map):
    """cand: candidate rows with columns ack_id, raw_entity_name, raw_sponsor_name, mgr, asset_sub_class,
    from_sub (original sub-class when the row is in the applied table, else None), to_sub (applied target).
    -> list of dicts (row index, cur, new, source, evidence) for rows whose sub-class should change,
    plus a list of (index, reason) skipped rows."""
    changes, skipped = [], []
    for i, r in cand.iterrows():
        cur = r.asset_sub_class
        applied = isinstance(r.get("to_sub"), str)
        if cur != GENERIC and not (applied and cur == r.to_sub):
            skipped.append((i, f"sub-class {cur!r} was changed outside this step"))
            continue
        new, src, ev = decide(r.raw_entity_name, r.raw_sponsor_name, r.mgr, mgr_map_, llm_map)
        if new != cur:
            changes.append(dict(idx=i, cur=cur, new=new, source=src or "revert", evidence=ev or "no evidence left"))
    return changes, skipped


# ---------------------------------------------------------------- Athena

def q(s):
    return "NULL" if s is None or (isinstance(s, float) and math.isnan(s)) else "'" + str(s).replace("'", "''") + "'"


def _wr():
    import awswrangler as wr
    return wr


def read(sql):
    return _wr().athena.read_sql_query(sql=sql, database=DB, workgroup=WORKGROUP, s3_output=S3_OUTPUT, ctas_approach=False)


def execute(sql):
    wr = _wr()
    qid = wr.athena.start_query_execution(sql=sql, database=DB, workgroup=WORKGROUP, s3_output=S3_OUTPUT, wait=False)
    wr.athena.wait_query(query_execution_id=qid)


def exists(table):
    return _wr().catalog.does_table_exist(database=DB, table=table)


def ack_clause(acks, col="ack_id"):
    return "" if acks is None else f" AND {col} IN ({','.join(q(a) for a in acks)})"


def chunks(acks):
    return [None] if acks is None else [acks[i:i + ACK_CHUNK] for i in range(0, len(acks), ACK_CHUNK)]


KEY_JOIN = ("{a}.ack_id = {h}.ack_id AND coalesce({a}.raw_entity_name, '') = coalesce({h}.raw_entity_name, '') "
            "AND coalesce({a}.raw_sponsor_name, '') = coalesce({h}.raw_sponsor_name, '')")
MGR = "coalesce(h.manager_parent_name, h.matched_manager_name)"


def fetch_manager_map(has_applied):
    """Whole table: a manager's evidence comes from every filing, not just the run's acks."""
    excl = (f" AND NOT EXISTS (SELECT 1 FROM {DB}.{APPLIED} a WHERE {KEY_JOIN.format(a='a', h='h')})"
            if has_applied else "")
    types = ", ".join(q(s) for s in SUB_TYPES)
    agg = read(f"""
        SELECT {MGR} AS mgr, h.asset_sub_class AS sub, sum(h.plan_investment_amt) AS amt, count(*) AS n
        FROM {DB}.{TARGET} h
        WHERE {MGR} IS NOT NULL AND h.asset_sub_class IN ({types}){excl}
        GROUP BY 1, 2""")
    agg["amt"] = pd.to_numeric(agg.amt, errors="coerce").fillna(0.0)
    return manager_map(agg)


def fetch_llm_map():
    if not exists(LLM_TABLE):
        return {}
    d = read(f"SELECT name_key, sub_class, evidence FROM {DB}.{LLM_TABLE} WHERE status = 'ACCEPTED'")
    return {k: (s, e) for k, s, e in zip(d.name_key, d.sub_class, d.evidence) if s in SUB_TYPES}


def fetch_mgr_llm():
    """{manager: sub_class} for ACCEPTED answers; ALT_SUBCLASS_MGR_LLM_CSV (local file) wins for dry runs."""
    path = os.environ.get("ALT_SUBCLASS_MGR_LLM_CSV")
    if path:
        d = pd.read_csv(path)
    elif exists(MGR_LLM_TABLE):
        d = read(f"SELECT manager, sub_class, status FROM {DB}.{MGR_LLM_TABLE}")
    else:
        return {}
    d = d[(d.status == "ACCEPTED") & d.sub_class.isin(SUB_TYPES)]
    return dict(zip(d.manager, d.sub_class))


def fetch_candidates(acks, has_applied):
    """Rows still 'Private Investments', plus rows this step typed earlier (so a lost reason reverts them)."""
    out = []
    for ch in chunks(acks):
        if has_applied:
            sql = f"""
                SELECT h.*, {MGR} AS mgr, a.from_sub_class AS from_sub, a.to_sub_class AS to_sub
                FROM {DB}.{TARGET} h
                LEFT JOIN {DB}.{APPLIED} a ON {KEY_JOIN.format(a='a', h='h')}
                WHERE (h.asset_sub_class = {q(GENERIC)} OR a.ack_id IS NOT NULL){ack_clause(ch, 'h.ack_id')}"""
        else:
            sql = f"""
                SELECT h.*, {MGR} AS mgr, CAST(NULL AS varchar) AS from_sub, CAST(NULL AS varchar) AS to_sub
                FROM {DB}.{TARGET} h WHERE h.asset_sub_class = {q(GENERIC)}{ack_clause(ch, 'h.ack_id')}"""
        out.append(read(sql))
    c = pd.concat(out, ignore_index=True)
    for col in ("ack_id", "raw_entity_name", "raw_sponsor_name", "mgr", "asset_sub_class", "from_sub", "to_sub"):
        c[col] = c[col].astype(object).where(c[col].notna(), None)
    if len(c):
        c["_amt"] = pd.to_numeric(c.plan_investment_amt, errors="coerce").fillna(0.0)
    return c


def row_json(r):
    keep = [k for k in r.index if not k.startswith("_") and k not in ("mgr", "from_sub", "to_sub")]
    return json.dumps({k: (None if pd.isna(r[k]) else str(r[k])) for k in keep}, default=str)


def summarize(cand, changes):
    if not changes:
        return "no changes"
    d = pd.DataFrame([dict(source=c["source"], new=c["new"], amt=cand.loc[c["idx"], "_amt"],
                           ack=cand.loc[c["idx"], "ack_id"]) for c in changes])
    t = d.groupby(["source", "new"]).agg(rows=("amt", "size"), filings=("ack", "nunique"), bn=("amt", "sum"))
    t["bn"] = (t.bn / 1e9).round(2)
    left = cand._amt.sum() - d.amt.sum() if len(cand) else 0
    return (f"{len(changes)} rows, ${d.amt.sum() / 1e9:,.2f}B of ${cand._amt.sum() / 1e9:,.2f}B candidates; "
            f"${left / 1e9:,.2f}B stays {GENERIC}\n{t.to_string()}")


def apply_changes(cand, changes):
    run_id = uuid.uuid4().hex[:12]
    run_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    for ddl in (LOG_DDL, APPLIED_DDL):
        execute(ddl)
    # one source row per key; same key twice in one filing gets the first decision for both
    seen, uniq = set(), []
    for c in changes:
        r = cand.loc[c["idx"]]
        k = (r.ack_id, r.raw_entity_name or "", r.raw_sponsor_name or "", c["cur"])
        if k not in seen:
            seen.add(k)
            uniq.append((r, c))
    log(f"run_id={run_id} run_at={run_at} UTC (Iceberg time-travel point); {len(uniq)} keys")

    logs = [f"({q(run_id)},TIMESTAMP {q(run_at)},'subclass_set',{q(TARGET)},{q(r.ack_id)},NULL,"
            f"{q(r.raw_entity_name)},{float(r._amt)},{q(PAIR)},0,NULL,{q(c['source'])},{q(c['new'])},{q(row_json(r))})"
            for r, c in uniq]
    for i in range(0, len(logs), BATCH):
        execute(f"INSERT INTO {DB}.{LOG_TABLE} VALUES\n" + ",\n".join(logs[i:i + BATCH]))

    for i in range(0, len(uniq), BATCH):
        part = uniq[i:i + BATCH]
        vals = ",\n".join(f"({q(r.ack_id)},{q(r.raw_entity_name or '')},{q(r.raw_sponsor_name or '')},{q(c['cur'])},{q(c['new'])})"
                          for r, c in part)
        execute(f"""
            MERGE INTO {DB}.{TARGET} t
            USING (VALUES {vals}) AS s(ack_id, ename, sname, cur, tgt)
            ON t.ack_id = s.ack_id AND coalesce(t.raw_entity_name, '') = s.ename
               AND coalesce(t.raw_sponsor_name, '') = s.sname AND t.asset_sub_class = s.cur
            WHEN MATCHED THEN UPDATE SET asset_sub_class = s.tgt""")
        # only keys typed by an earlier run have a state row; a long OR list fails in Athena (2026-12-07), so chunk
        prev = [r for r, _ in part if isinstance(r.get("to_sub"), str)]
        for j in range(0, len(prev), DELETE_CHUNK):
            keys = "\n OR ".join(f"(ack_id = {q(r.ack_id)} AND coalesce(raw_entity_name, '') = {q(r.raw_entity_name or '')} "
                                 f"AND coalesce(raw_sponsor_name, '') = {q(r.raw_sponsor_name or '')})"
                                 for r in prev[j:j + DELETE_CHUNK])
            execute(f"DELETE FROM {DB}.{APPLIED} WHERE {keys}")
        ins = [f"({q(r.ack_id)},{q(r.raw_entity_name)},{q(r.raw_sponsor_name)},{q(GENERIC)},{q(c['new'])},"
               f"{q(c['source'])},{q(c['evidence'])},{q(run_id)},TIMESTAMP {q(run_at)})"
               for r, c in part if c["new"] != GENERIC]
        if ins:
            execute(f"INSERT INTO {DB}.{APPLIED} VALUES\n" + ",\n".join(ins))
        log(f"ok batch {i // BATCH + 1}: {len(part)} keys")
    return run_id, run_at


def run(acks, apply, out=None):
    """acks: list or None (= whole table). Returns run_id, or None for a dry run / nothing to do.
    out: optional CSV path for every decided change (review aid)."""
    if os.environ.get("ALT_SUBCLASS_REFINE", "1") == "0":
        log("skipped: ALT_SUBCLASS_REFINE=0")
        return None
    has_applied = exists(APPLIED)
    raw = fetch_manager_map(has_applied)
    mmap = gate_manager_map(raw, fetch_mgr_llm())
    lmap = fetch_llm_map()
    cand = fetch_candidates(acks, has_applied)
    log(f"evidence: {len(raw)} single-type managers, {len(mmap)} confirmed by AI, {len(lmap)} accepted AI names; "
        f"{len(cand)} candidate rows")
    changes, skipped = plan_changes(cand, mmap, lmap)
    for i, why in skipped[:20]:
        log(f"skipped ack={cand.loc[i, 'ack_id']} name={cand.loc[i, 'raw_entity_name']!r}: {why}")
    log(summarize(cand, changes))
    if out and changes:
        d = cand.loc[[c["idx"] for c in changes], ["ack_id", "raw_entity_name", "raw_sponsor_name", "mgr", "_amt"]].copy()
        d["cur"], d["new"] = [c["cur"] for c in changes], [c["new"] for c in changes]
        d["source"], d["evidence"] = [c["source"] for c in changes], [c["evidence"] for c in changes]
        d.to_csv(out, index=False)
        log(f"wrote {out}")
    if not changes or not apply:
        return None
    run_id, run_at = apply_changes(cand, changes)
    after = fetch_candidates(acks, True)
    left, _ = plan_changes(after, mmap, lmap)
    log(f"verify run_id={run_id}: {len(left)} rows still differ from their decision")
    if left:
        sys.exit(f"VERIFY FAILED run_id={run_id}; see {DB}.{LOG_TABLE} pair={PAIR}")
    return run_id


def undo(run_id, apply):
    d = read(f"SELECT ack_id, raw_entity_name, kept_name, row_json FROM {DB}.{LOG_TABLE} "
             f"WHERE pair = {q(PAIR)} AND action = 'subclass_set' AND run_id = {q(run_id)}")
    log(f"undo {run_id}: {len(d)} logged changes; {'APPLY' if apply else 'dry run'}")
    if not apply or not len(d):
        return
    rows = []
    for a, n, new, rj in zip(d.ack_id, d.raw_entity_name, d.kept_name, d.row_json):
        before = json.loads(rj)
        rows.append((a, n or "", before.get("raw_sponsor_name") or "", new, before.get("asset_sub_class")))
    for i in range(0, len(rows), BATCH):
        part = rows[i:i + BATCH]
        vals = ",\n".join(f"({q(a)},{q(n)},{q(s)},{q(new)},{q(old)})" for a, n, s, new, old in part)
        execute(f"""
            MERGE INTO {DB}.{TARGET} t
            USING (VALUES {vals}) AS s(ack_id, ename, sname, cur, tgt)
            ON t.ack_id = s.ack_id AND coalesce(t.raw_entity_name, '') = s.ename
               AND coalesce(t.raw_sponsor_name, '') = s.sname AND t.asset_sub_class = s.cur
            WHEN MATCHED THEN UPDATE SET asset_sub_class = s.tgt""")
    execute(f"DELETE FROM {DB}.{APPLIED} WHERE run_id = {q(run_id)}")
    log(f"undo {run_id}: done")


# ---------------------------------------------------------------- AI lookup (manual CLI only)

LLM_MODEL = os.getenv("ALT_SUBCLASS_LLM_MODEL", "gemini-2.5-flash")
LLM_URL = f"https://generativelanguage.googleapis.com/v1beta/models/{LLM_MODEL}:generateContent"
LLM_BATCH = 40
LLM_PROMPT = """Each line below is a private fund held by a US pension or retirement plan, as printed on its Form 5500 schedule of assets, with the manager we matched (may be blank).
Classify each fund's strategy as exactly one of: "Private Equity" (buyout, growth, venture, secondaries, co-investment, PE fund of funds), "Private Credit" (direct lending, mezzanine, distressed debt, credit opportunities), "Real Estate", "Infrastructure" (incl. energy transition, utilities, transport), "Hedge Fund" (incl. multi-strategy, macro, long/short, fund of hedge funds), or "Unknown".
Rules: answer "Unknown" unless you actually know this fund or fund family; do not infer from generic words alone. confidence HIGH only when you know the fund family's strategy for certain.
Reply with ONLY a JSON array, one object per line, same order: [{{"i": 1, "sub_class": "...", "confidence": "HIGH"|"MEDIUM"|"LOW", "evidence": "few words"}}]

{lines}"""


def _gemini(key, prompt):
    import requests
    body = {"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0}}
    for attempt in range(4):
        try:
            r = requests.post(LLM_URL, headers={"x-goog-api-key": key}, json=body, timeout=180)
            if r.status_code == 402:
                raise RuntimeError(f"HTTP 402 (credits): {r.text[:150]}")
            if r.status_code in (429, 500, 503):
                time.sleep(5 * (attempt + 1))
                continue
            r.raise_for_status()
            text = "".join(p.get("text", "") for p in r.json()["candidates"][0].get("content", {}).get("parts", []))
            m = re.search(r"\[.*\]", text, re.S)
            return json.loads(m.group(0)) if m else []
        except RuntimeError:
            raise
        except Exception as exc:  # noqa: BLE001 - retry, then give up on this batch only
            log(f"gemini error (try {attempt + 1}): {str(exc)[:150]}")
            time.sleep(5 * (attempt + 1))
    return []


OPENAI_URL = "https://api.openai.com/v1/chat/completions"
OPENAI_MODEL = os.getenv("ALT_SUBCLASS_OPENAI_MODEL", os.getenv("OPENAI_MODEL", "gpt-4.1-mini"))


def _openai(key, prompt):
    import requests
    body = {"model": OPENAI_MODEL, "temperature": 0,
            "messages": [{"role": "system", "content": "Return only the JSON array asked for."},
                         {"role": "user", "content": prompt}]}
    for attempt in range(4):
        try:
            r = requests.post(OPENAI_URL, headers={"Authorization": f"Bearer {key}"}, json=body, timeout=180)
            if r.status_code in (401, 402, 403):
                raise RuntimeError(f"HTTP {r.status_code}: {r.text[:150]}")
            if r.status_code in (429, 500, 503):
                time.sleep(5 * (attempt + 1))
                continue
            r.raise_for_status()
            text = r.json()["choices"][0]["message"]["content"]
            m = re.search(r"\[.*\]", text, re.S)
            return json.loads(m.group(0)) if m else []
        except RuntimeError:
            raise
        except Exception as exc:  # noqa: BLE001
            log(f"openai error (try {attempt + 1}): {str(exc)[:150]}")
            time.sleep(5 * (attempt + 1))
    return []


def _asker():
    """(ask(prompt) -> list, model name): Gemini when GEMINI_API_KEY is set, else OpenAI (OPENAI_API_KEY)."""
    g, o = os.getenv("GEMINI_API_KEY"), os.getenv("OPENAI_API_KEY")
    if g:
        return (lambda p: _gemini(g, p)), LLM_MODEL
    if o:
        return (lambda p: _openai(o, p)), OPENAI_MODEL
    sys.exit("neither GEMINI_API_KEY nor OPENAI_API_KEY is set")


def llm_status(ans):
    sub, conf = ans.get("sub_class"), str(ans.get("confidence", "")).upper()
    if sub not in SUB_TYPES:
        return "UNKNOWN"
    return "ACCEPTED" if conf == "HIGH" else "REVIEW"


def llm_lookup(top_filings, max_names, apply):
    """Ask about fund names that stay 'Private Investments' after the name and manager tiers, largest
    dollars first, limited to the top_filings largest filings by 'Private Investments' dollars."""
    has_applied = exists(APPLIED)
    mmap = fetch_manager_map(has_applied)
    known = set(fetch_llm_map())
    if exists(LLM_TABLE):
        known |= set(read(f"SELECT name_key FROM {DB}.{LLM_TABLE}").name_key)
    top = read(f"""
        SELECT ack_id FROM (SELECT ack_id, row_number() OVER (ORDER BY sum(plan_investment_amt) DESC) rk
                            FROM {DB}.{TARGET} WHERE asset_sub_class = {q(GENERIC)} GROUP BY 1) WHERE rk <= {int(top_filings)}""")
    cand = fetch_candidates(sorted(set(top.ack_id)), has_applied)
    cand = cand[cand.asset_sub_class == GENERIC]
    rows = []
    for _, r in cand.iterrows():
        sub, _, _ = decide(r.raw_entity_name, r.raw_sponsor_name, r.mgr, mmap, {})
        k = name_key(r.raw_entity_name)
        if sub == GENERIC and k and k not in known:
            rows.append((k, r.raw_entity_name, r.mgr, r._amt))
    names = (pd.DataFrame(rows, columns=["k", "name", "mgr", "amt"])
             .groupby("k").agg(name=("name", "first"), mgr=("mgr", "first"), amt=("amt", "sum"))
             .sort_values("amt", ascending=False))
    todo = names.head(max_names)
    log(f"AI lookup: {len(names)} new names (${names.amt.sum() / 1e9:,.1f}B) in top {top_filings} filings; "
        f"this run {len(todo)} names (${todo.amt.sum() / 1e9:,.1f}B) in {math.ceil(len(todo) / LLM_BATCH)} calls")
    if not apply or not len(todo):
        return
    ask, model = _asker()
    log(f"model: {model}")
    execute(LLM_DDL)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    items = list(todo.itertuples())
    stats = {}
    for b in range(0, len(items), LLM_BATCH):
        part = items[b:b + LLM_BATCH]
        lines = "\n".join(f"{j + 1}. {it.name} | manager: {it.mgr or ''}" for j, it in enumerate(part))
        ans = {int(a.get("i", 0)): a for a in ask(LLM_PROMPT.format(lines=lines)) if isinstance(a, dict)}
        vals = []
        for j, it in enumerate(part):
            a = ans.get(j + 1)
            if not a:
                continue  # no answer: asked again next run
            st = llm_status(a)
            stats[st] = stats.get(st, 0) + 1
            vals.append(f"({q(it.Index)},{q(it.name)},{q(it.mgr)},{q(a.get('sub_class'))},{q(a.get('confidence'))},"
                        f"{q(str(a.get('evidence', ''))[:300])},{q(st)},{q(model)},TIMESTAMP {q(now)})")
        if vals:
            execute(f"INSERT INTO {DB}.{LLM_TABLE} VALUES\n" + ",\n".join(vals))
        log(f"batch {b // LLM_BATCH + 1}: {len(vals)}/{len(part)} answered; totals {stats}")


MGR_PROMPT = """Each line below is an investment manager (firm) that runs private funds held by US pension plans, with the fund type our data shows most for that firm.
For each firm say what kind of private funds it is best known for: exactly one of "Private Equity" (buyout, growth, venture, secondaries), "Private Credit", "Real Estate", "Infrastructure", "Hedge Fund", "Multi-strategy" (several of these at scale), or "Unknown".
Answer from what you know about the firm; ignore our label if you know better. "Unknown" if you do not know the firm. confidence HIGH only when you are sure.
Reply with ONLY a JSON array, one object per line, same order: [{{"i": 1, "sub_class": "...", "confidence": "HIGH"|"MEDIUM"|"LOW", "evidence": "few words"}}]

{lines}"""


def mgr_llm_load(csv_path, apply):
    """Insert saved answers (from --mgr-llm-lookup --csv) for managers not yet in MGR_LLM_TABLE."""
    d = pd.read_csv(csv_path)
    if exists(MGR_LLM_TABLE):
        d = d[~d.manager.isin(set(read(f"SELECT manager FROM {DB}.{MGR_LLM_TABLE}").manager))]
    log(f"load {csv_path}: {len(d)} new managers ({d.status.value_counts().to_dict()}); {'APPLY' if apply else 'dry run'}")
    if not apply or not len(d):
        return
    execute(MGR_LLM_DDL)
    d = d.astype(object).where(d.notna(), None)
    vals = [f"({q(r.manager)},{q(r.sub_class)},{q(r.confidence)},{q(r.evidence)},{q(r.status)},{q(r.model)},"
            f"TIMESTAMP {q(r.looked_up_at)})" for r in d.itertuples()]
    for i in range(0, len(vals), BATCH):
        execute(f"INSERT INTO {DB}.{MGR_LLM_TABLE} VALUES\n" + ",\n".join(vals[i:i + BATCH]))
    log(f"inserted {len(vals)} rows into {MGR_LLM_TABLE}")


def mgr_llm_lookup(max_n, csv_path, apply):
    """Ask the model (no web search) for each single-type manager's main strategy. Always writes csv_path;
    --apply also inserts into MGR_LLM_TABLE. Managers already in the table or CSV are skipped."""
    raw = fetch_manager_map(exists(APPLIED))
    known = set()
    if csv_path and os.path.exists(csv_path):
        known |= set(pd.read_csv(csv_path).manager)
    if exists(MGR_LLM_TABLE):
        known |= set(read(f"SELECT manager FROM {DB}.{MGR_LLM_TABLE}").manager)
    todo = [(m, v[0]) for m, v in sorted(raw.items()) if m not in known][:max_n]
    log(f"manager AI lookup: {len(raw)} single-type managers, {len(todo)} to ask in {math.ceil(len(todo) / LLM_BATCH)} calls")
    if not todo:
        return
    ask, model = _asker()
    log(f"model: {model}")
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    rows, stats = [], {}
    for b in range(0, len(todo), LLM_BATCH):
        part = todo[b:b + LLM_BATCH]
        lines = "\n".join(f"{j + 1}. {m} | our label: {s}" for j, (m, s) in enumerate(part))
        ans = {int(a.get("i", 0)): a for a in ask(MGR_PROMPT.format(lines=lines)) if isinstance(a, dict)}
        for j, (m, _) in enumerate(part):
            a = ans.get(j + 1)
            if not a:
                continue
            st = llm_status(a)
            stats[st] = stats.get(st, 0) + 1
            rows.append(dict(manager=m, sub_class=a.get("sub_class"), confidence=a.get("confidence"),
                             evidence=str(a.get("evidence", ""))[:300], status=st, model=model, looked_up_at=now))
        log(f"batch {b // LLM_BATCH + 1}: totals {stats}")
    d = pd.DataFrame(rows)
    if csv_path:
        d.to_csv(csv_path, mode="a", header=not os.path.exists(csv_path), index=False)
        log(f"wrote {len(d)} answers to {csv_path}")
    if apply and len(d):
        execute(MGR_LLM_DDL)
        vals = [f"({q(r.manager)},{q(r.sub_class)},{q(r.confidence)},{q(r.evidence)},{q(r.status)},{q(r.model)},"
                f"TIMESTAMP {q(r.looked_up_at)})" for r in d.itertuples()]
        for i in range(0, len(vals), BATCH):
            execute(f"INSERT INTO {DB}.{MGR_LLM_TABLE} VALUES\n" + ",\n".join(vals[i:i + BATCH]))
        log(f"inserted {len(vals)} rows into {MGR_LLM_TABLE}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ack-ids")
    ap.add_argument("--ack-file")
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--undo-run")
    ap.add_argument("--llm-lookup", action="store_true")
    ap.add_argument("--mgr-llm-lookup", action="store_true")
    ap.add_argument("--mgr-llm-load", help="CSV of saved manager answers to insert into the table")
    ap.add_argument("--csv", help="--mgr-llm-lookup: local CSV for answers (read with ALT_SUBCLASS_MGR_LLM_CSV)")
    ap.add_argument("--top-filings", type=int, default=200)
    ap.add_argument("--max", type=int, default=500)
    ap.add_argument("--out", help="CSV of decided changes (dry run review)")
    a = ap.parse_args()
    if a.undo_run:
        return undo(a.undo_run, a.apply)
    if a.mgr_llm_load:
        return mgr_llm_load(a.mgr_llm_load, a.apply)
    if a.mgr_llm_lookup:
        return mgr_llm_lookup(a.max, a.csv, a.apply)
    if a.llm_lookup:
        return llm_lookup(a.top_filings, a.max, a.apply)
    acks = None
    if not a.all:
        acks = (a.ack_ids or "").split(",") + (open(a.ack_file).read().split() if a.ack_file else [])
        acks = sorted({x.strip() for x in acks if x.strip()})
        if not acks:
            sys.exit("give --ack-ids, --ack-file or --all")
    log(f"scope: {'ALL' if acks is None else len(acks)} acks; {'APPLY' if a.apply else 'dry run'}")
    run(acks, a.apply, a.out)


if __name__ == "__main__":
    main()
