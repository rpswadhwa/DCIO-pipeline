"""Shared-schedule copies in plan_alternatives_history (2026-12-02).

Some sponsors attach ONE pooled schedule of investments to every plan's filing. Each filing then
carries the whole pool's line instead of its own share: the Major League Baseball club plans
(non-uniformed personnel, office employees, umpires) each list "SEI HDG SPC" at $230.9M (2024) /
$263.4M (2025) while each plan's own Schedule H puts $5-55M on the partnership/JV line. 26 + 20
filings, $11.3B counted where about $0.5B is real.

A line is a shared-schedule copy when:
  - the same name and the same amount (to the dollar, >= $1M) sit in plan_holdings_staging on at
    least MIN_COPIES different filings, and
  - in this filing, the copies add up to more than 110% of what the filing's own Schedule H leaves
    for them: cap = joint venture + real estate + 103-12 + other investments
    (plan_asset_allocation), minus the filing's other alternatives rows.
Staging is the reference because it keeps the printed amounts: rows already scaled here no longer
match each other in the alternatives table.

Fix: scale each copy in the filing by cap / (sum of its copies), so the filing keeps exactly what
its own Schedule H certifies; a cap of 0 deletes the copy. A filing with no plan_asset_allocation
row is reported and left alone. An amended filing of one plan repeats its own amounts, but its
copies fit its own cap, so it is never touched.

Runs inside src.dedup_alt_holdings (after the cross-table dedup), which already runs after every
alternatives route (run.sh, process_page_request.sh, batch_chunks.py). A re-route rewrites the
pooled amount; the next dedup run scales it again.

Before that, purge_non_holding() deletes rows whose name is never a holding
(post_extract_validator.ALT_NON_HOLDING_REGEX: repo legs, roll-forward and total lines, receivables,
STIF / T-bill / money-market cash) from the alternatives table and the override table. The router
no longer writes them; this clears rows kept from earlier runs (manual:* rows survive a re-route).

Every change is logged to default.alt_holding_dedup_log (pair 'shared_schedule' or 'non_holding',
action 'shared_scale' / 'shared_delete' / 'non_holding_delete', full row before the change in
row_json) before it is made.

Usage:
  python3.11 -m src.alt_shared_schedule --ack-ids A,B          # dry run
  python3.11 -m src.alt_shared_schedule --all --apply
  python3.11 -m src.alt_shared_schedule --undo-run RUN_ID --apply   # put a run's rows back
"""
import argparse
import json
import math
import os
import sys
import uuid
from datetime import datetime, timezone

import awswrangler as wr
import pandas as pd

from .post_extract_validator import ALT_NON_HOLDING_REGEX

DB = "default"
WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "primary")
S3_OUTPUT = os.environ.get("ATHENA_STAGING_S3", "s3://retirementinsights-silver/athena-results/dcio_staging/")
STAGING = os.environ.get("HOLDINGS_STAGING_TABLE", "plan_holdings_staging") or "plan_holdings_staging"
TARGET = "plan_alternatives_history"
OVERRIDES = "alt_manual_research_overrides"
LOG_TABLE = "alt_holding_dedup_log"
PAIR = "shared_schedule"
MIN_COPIES = 3
MIN_AMT = 1_000_000
TOLERANCE = 1.10
ACK_CHUNK = 300

# Same table as src.dedup_alt_holdings.LOG_DDL; repeated so this module runs on its own.
LOG_DDL = f"""
CREATE TABLE IF NOT EXISTS {DB}.{LOG_TABLE} (
    run_id string, run_at timestamp, action string, table_name string, ack_id string,
    row_order string, raw_entity_name string, plan_investment_amt double, pair string,
    match_tier int, sch_d_code string, kept_table string, kept_name string, row_json string
)
LOCATION 's3://retirementinsights-silver/iceberg-warehouse/{LOG_TABLE}'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET', 'write_compression' = 'ZSTD')
"""


def log(msg):
    print(f"[alt_shared_schedule] {msg}", flush=True)


def q(s):
    return "NULL" if s is None or (isinstance(s, float) and math.isnan(s)) else "'" + str(s).replace("'", "''") + "'"


def read(sql):
    return wr.athena.read_sql_query(sql=sql, database=DB, workgroup=WORKGROUP, s3_output=S3_OUTPUT, ctas_approach=False)


def execute(sql):
    qid = wr.athena.start_query_execution(sql=sql, database=DB, workgroup=WORKGROUP, s3_output=S3_OUTPUT, wait=False)
    wr.athena.wait_query(query_execution_id=qid)


def ack_clause(acks, col="ack_id"):
    return "" if acks is None else f" AND {col} IN ({','.join(q(a) for a in acks)})"


def chunks(acks):
    return [None] if acks is None else [acks[i:i + ACK_CHUNK] for i in range(0, len(acks), ACK_CHUNK)]


def name_key(name):
    return " ".join(str(name or "").lower().split())


def amt_round(v):
    v = float(v)
    return math.copysign(math.floor(abs(v) + 0.5), v)


def shared_keys():
    """(name key, rounded amount) pairs printed on >= MIN_COPIES filings in staging."""
    d = read(f"""
        SELECT nk, amt, count(DISTINCT ack_id) n_acks FROM (
            SELECT ack_id, regexp_replace(lower(trim(raw_entity_name)), '\\s+', ' ') nk,
                   round(CAST(plan_investment_amt AS double)) amt
            FROM {DB}.{STAGING}
            WHERE CAST(plan_investment_amt AS double) >= {MIN_AMT} AND raw_entity_name IS NOT NULL)
        GROUP BY 1, 2 HAVING count(DISTINCT ack_id) >= {MIN_COPIES}""")
    return {(k, float(a)): int(n) for k, a, n in zip(d.nk, d.amt, d.n_acks)}


def fetch(acks):
    rows, cert = [], []
    for ch in chunks(acks):
        rows.append(read(f"SELECT * FROM {DB}.{TARGET} WHERE true{ack_clause(ch)}"))
        cert.append(read(f"""
            SELECT ack_id,
                   coalesce(max(TRY_CAST(nullif(trim(amt_joint_venture), '') AS double)), 0)
                 + coalesce(max(TRY_CAST(nullif(trim(amt_real_estate), '') AS double)), 0)
                 + coalesce(max(TRY_CAST(nullif(trim(amt_103_12), '') AS double)), 0)
                 + coalesce(max(TRY_CAST(nullif(trim(amt_other_invest), '') AS double)), 0) AS cap
            FROM {DB}.plan_asset_allocation WHERE true{ack_clause(ch)} GROUP BY 1"""))
    live = pd.concat(rows, ignore_index=True)
    live["ack_id"] = live.ack_id.astype(str)
    live["_amt"] = pd.to_numeric(live.plan_investment_amt, errors="coerce")
    c = pd.concat(cert, ignore_index=True)
    return live, {str(a): float(v) for a, v in zip(c.ack_id, c.cap)}


def find_actions(live, cap, shared):
    """One dict per changed row: row index, op, new amount, factor."""
    live = live.copy()
    live["_nk"] = live.raw_entity_name.map(name_key)
    live["_shared"] = [(k, amt_round(a)) in shared if pd.notna(a) and a >= MIN_AMT else False
                       for k, a in zip(live._nk, live._amt)]
    acts, skipped = [], []
    for ack, g in live[live._shared].groupby("ack_id"):
        copies = g._amt.sum()
        if ack not in cap:
            skipped.append((ack, round(copies / 1e6, 2), "no plan_asset_allocation row"))
            continue
        others = live[(live.ack_id == ack) & ~live._shared & (live._amt > 0)]._amt.sum()
        room = max(cap[ack] - others, 0.0)
        if copies <= TOLERANCE * room:
            continue
        factor = room / copies
        for i, r in g.iterrows():
            new = round(float(r._amt) * factor, 2)
            acts.append(dict(row=i, op="shared_delete" if new < 1 else "shared_scale", new=new, factor=factor,
                             n_copies=shared[(r._nk, amt_round(r._amt))], cap=cap[ack], others=others))
    return acts, skipped


def row_json(series):
    return json.dumps({k: (None if (isinstance(v, float) and math.isnan(v)) else
                           v.isoformat() if hasattr(v, "isoformat") else
                           v.item() if hasattr(v, "item") else v)
                       for k, v in series.items() if not str(k).startswith("_")}, default=str)


def where_row(r, amt):
    return (f"ack_id = {q(r.ack_id)} AND raw_entity_name = {q(r.raw_entity_name)} "
            f"AND raw_sponsor_name IS NOT DISTINCT FROM {q(r.raw_sponsor_name if pd.notna(r.raw_sponsor_name) else None)} "
            f"AND plan_investment_amt = CAST({float(amt):.2f} AS decimal(18,2))")


def apply_actions(live, acts):
    run_id = uuid.uuid4().hex[:12]
    run_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    execute(LOG_DDL)
    vals = []
    for x in acts:
        r = live.loc[x["row"]]
        note = f"factor={x['factor']:.6f};new={x['new']:.2f};copies={x['n_copies']};cap={x['cap']:.2f};others={x['others']:.2f}"
        vals.append(f"({q(run_id)},TIMESTAMP {q(run_at)},{q(x['op'])},{q(TARGET)},{q(r.ack_id)},NULL,"
                    f"{q(r.raw_entity_name)},{float(r._amt)!r},{q(PAIR)},0,NULL,{q(TARGET)},{q(note)},{q(row_json(r))})")
    for i in range(0, len(vals), 200):
        execute(f"INSERT INTO {DB}.{LOG_TABLE} VALUES\n" + ",\n".join(vals[i:i + 200]))
    log(f"run_id={run_id} run_at={run_at} UTC; {len(acts)} rows logged")
    for x in acts:  # one statement per row: few rows, and each must hit exactly its own line
        r = live.loc[x["row"]]
        if x["op"] == "shared_delete":
            execute(f"DELETE FROM {DB}.{TARGET} WHERE {where_row(r, r._amt)}")
        else:
            execute(f"UPDATE {DB}.{TARGET} SET plan_investment_amt = CAST({x['new']:.2f} AS decimal(18,2)) "
                    f"WHERE {where_row(r, r._amt)}")
    after, _ = fetch(sorted({live.loc[x['row']].ack_id for x in acts}))
    left = sum(int(((after.ack_id == live.loc[x['row']].ack_id) & (after.raw_entity_name == live.loc[x['row']].raw_entity_name)
                    & (after._amt.round(2) == round(float(live.loc[x['row']]._amt), 2))).sum()) for x in acts)
    log(f"verify: rows still at the pooled amount {left}")
    if left:
        sys.exit(f"VERIFY FAILED run_id={run_id}; see {DB}.{LOG_TABLE}")
    return run_id


def undo(run_id, apply):
    lg = read(f"SELECT * FROM {DB}.{LOG_TABLE} WHERE pair IN ({q(PAIR)}, 'non_holding') AND run_id = {q(run_id)}")
    log(f"undo {run_id}: {len(lg)} logged rows")
    if lg.empty or not apply:
        return
    for r in lg.itertuples():
        d = json.loads(r.row_json)
        orig = pd.Series(d)
        cols = read(f"SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = '{DB}' "
                    f"AND table_name = {q(r.table_name)} ORDER BY ordinal_position")
        if r.action == "shared_scale":
            new = float(dict(p.split("=") for p in r.kept_name.split(";"))["new"])
            execute(f"UPDATE {DB}.{TARGET} SET plan_investment_amt = CAST({float(r.plan_investment_amt):.2f} AS decimal(18,2)) "
                    f"WHERE {where_row(orig, new)}")
        else:
            v = []
            for c, t in zip(cols.column_name, cols.data_type):
                x = d.get(c)
                if x is None or (isinstance(x, str) and x in ("<NA>", "NaT", "nan", "None")):
                    v.append("NULL")
                elif t.startswith("timestamp"):
                    v.append(f"CAST({q(str(x).replace('T', ' '))} AS timestamp)")
                elif t == "boolean":
                    v.append(f"CAST({q(str(x).lower())} AS boolean)")
                elif t.startswith("varchar"):
                    v.append(q(x))
                else:
                    v.append(f"CAST({q(x)} AS {t})")
            execute(f"INSERT INTO {DB}.{r.table_name} ({','.join(cols.column_name)}) VALUES ({','.join(v)})")
    log(f"undo {run_id} done")


def num(v):
    """SQL literal for an amount; blank / non-numeric -> NULL."""
    x = pd.to_numeric(v, errors="coerce")
    return "NULL" if pd.isna(x) else repr(float(x))


def purge_non_holding(acks, apply):
    """Delete ALT_NON_HOLDING_REGEX rows from the alternatives table (these acks) and from the
    override table (any ack, so a re-route can't bring them back). Logged first."""
    cond = f"regexp_like(lower(coalesce(raw_entity_name, '')), '{ALT_NON_HOLDING_REGEX}')"
    found = []
    for table, scope in ((TARGET, acks), (OVERRIDES, None)):
        for ch in chunks(scope):
            d = read(f"SELECT * FROM {DB}.{table} WHERE {cond}{ack_clause(ch)}")
            if len(d):
                found.append((table, ch, d))
    n = sum(len(d) for _, _, d in found)
    if not n:
        log("non-holding lines: none")
        return None
    for table, _, d in found:
        amt = pd.to_numeric(d.plan_investment_amt, errors="coerce")
        log(f"non-holding lines in {table}: {len(d)} rows ${amt.sum() / 1e6:,.1f}M\n"
            + d.assign(m=amt / 1e6).groupby("raw_entity_name").m.agg(["size", "sum"]).round(1)
                .sort_values("sum", ascending=False).head(25).to_string())
    if not apply:
        return None
    run_id = uuid.uuid4().hex[:12]
    run_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    execute(LOG_DDL)
    vals = [f"({q(run_id)},TIMESTAMP {q(run_at)},'non_holding_delete',{q(table)},{q(r.ack_id)},NULL,"
            f"{q(r.raw_entity_name)},{num(r.plan_investment_amt)},'non_holding',0,"
            f"NULL,NULL,NULL,{q(row_json(r))})"
            for table, _, d in found for _, r in d.iterrows()]
    for i in range(0, len(vals), 200):
        execute(f"INSERT INTO {DB}.{LOG_TABLE} VALUES\n" + ",\n".join(vals[i:i + 200]))
    for table, ch, _ in found:
        execute(f"DELETE FROM {DB}.{table} WHERE {cond}{ack_clause(ch)}")
    left = sum(len(read(f"SELECT 1 FROM {DB}.{table} WHERE {cond}{ack_clause(ch)}")) for table, ch, _ in found)
    log(f"non-holding run_id={run_id}: {n} rows deleted; left {left}")
    if left:
        sys.exit(f"VERIFY FAILED run_id={run_id}")
    return run_id


def run(acks, apply):
    """acks: list or None (= whole table). Returns the run_id, or None for a dry run / nothing to do."""
    purge_non_holding(acks, apply)
    shared = shared_keys()
    live, cap = fetch(acks)
    acts, skipped = find_actions(live, cap, shared)
    for s in skipped:
        log(f"skipped ack={s[0]} copies ${s[1]}M: {s[2]}")
    if acts:
        a = pd.DataFrame([dict(op=x["op"], ack=live.loc[x["row"]].ack_id, name=live.loc[x["row"]].raw_entity_name,
                               old=live.loc[x["row"]]._amt / 1e6, new=x["new"] / 1e6) for x in acts])
        log(f"{len(acts)} rows in {a.ack.nunique()} filings: ${a.old.sum():,.1f}M -> ${a.new.sum():,.1f}M\n"
            + a.groupby(["op", "name"]).agg(rows=("ack", "size"), old_m=("old", "sum"), new_m=("new", "sum")).round(1).to_string())
    else:
        log("no shared-schedule copies over cap")
    if not acts or not apply:
        return None
    return apply_actions(live, acts)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ack-ids")
    ap.add_argument("--ack-file")
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--undo-run")
    a = ap.parse_args()
    if a.undo_run:
        return undo(a.undo_run, a.apply)
    acks = None
    if not a.all:
        acks = (a.ack_ids or "").split(",") + (open(a.ack_file).read().split() if a.ack_file else [])
        acks = sorted({x.strip() for x in acks if x.strip()})
        if not acks:
            sys.exit("give --ack-ids, --ack-file or --all")
    log(f"scope: {'ALL' if acks is None else len(acks)} acks; {'APPLY' if a.apply else 'dry run'}")
    run(acks, a.apply)


if __name__ == "__main__":
    main()
