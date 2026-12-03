"""Load an approved, ack-scoped override list into alt_manual_research_overrides (2026-12-01).

The alternatives router (post_extract_validator._route_alternatives_chunk) routes every staging row
that matches an override row first, ahead of all pattern passes. Rows whose classification_method
matches ALT_OVERRIDE_ACK_SCOPED_REGEX apply to their own ack_id only, so a list proven from one
filing's PDF never routes the same fund name in a filing nobody checked.

Input CSV (one row per staging line; extra columns such as page/evidence/printed_line are kept in
the file as the audit trail and ignored here):
  ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt, asset_type, asset_sub_class,
  asset_class, classification_confidence, classification_method, manual_review_required,
  validation_status

Lists so far:
  config/alt_overrides/jv_typing_20261201.csv -- 95 DB filings whose partnership/JV lines were read
  but typed wrong or blank. manual:pdf_heading_evidence_20261201 = printed under a partnership / JV /
  private-equity / hedge-fund heading on the PDF page (tools/alt_pdf_evidence); manual:lp_name_20261201
  = no heading proof, routed on an L.P./Partnership fund name (user decision 2026-12-01).

Idempotent: --apply deletes every override row carrying the list's classification_method values,
then inserts the list. Keys already held by a non-scoped (all-filings) override row are skipped:
that row routes them anyway, and keeping both would insert the line twice.

After loading, re-route the list's ack_ids (ALT_MANAGER_LLM=0) and run src.dedup_alt_holdings on
them so lines also sitting in plan_mf_history_v3 keep one copy.

Usage:
  python3.11 -m src.load_alt_overrides --csv config/alt_overrides/jv_typing_20261201.csv          # dry run
  python3.11 -m src.load_alt_overrides --csv ... --apply
  python3.11 -m src.load_alt_overrides --csv ... --acks-out acks.txt   # write the list's ack_ids
"""
import argparse, csv, hashlib, os, re, sys, time
import boto3

from src.post_extract_validator import ALT_NON_HOLDING_REGEX, ALT_OVERRIDE_ACK_SCOPED_REGEX

DB = os.getenv("GLUE_DB", "default")
TABLE = f"{DB}.alt_manual_research_overrides"
OUT = os.getenv("ATHENA_STAGING_S3", "s3://retirementinsights-silver/athena-results/dcio_staging/")
REGION = os.getenv("AWS_REGION", "us-east-1")
MAX_SQL = 200000
ath = boto3.client("athena", region_name=REGION)


def run(sql):
    qid = ath.start_query_execution(QueryString=sql, QueryExecutionContext={"Database": DB},
                                    ResultConfiguration={"OutputLocation": OUT})["QueryExecutionId"]
    while True:
        st = ath.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"): break
        time.sleep(1.5)
    if st["State"] != "SUCCEEDED":
        raise SystemExit(f"query {st['State']}: {st.get('StateChangeReason')}\n{sql[:300]}")
    rows = []
    for page in ath.get_paginator("get_query_results").paginate(QueryExecutionId=qid):
        for r in page["ResultSet"]["Rows"]:
            rows.append([c.get("VarCharValue") for c in r["Data"]])
    return rows[1:]


def lit(v):
    return "NULL" if v is None or v == "" else "'" + str(v).replace("'", "''") + "'"


def key(r):
    return (r["raw_entity_name"].strip().lower(), (r["raw_sponsor_name"] or "").strip().lower())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--acks-out")
    a = ap.parse_args()
    rows = list(csv.DictReader(open(a.csv, encoding="utf-8")))
    # 2026-12-02: repo / total / cash lines are never holdings (the router drops them anyway)
    junk = [r for r in rows if re.search(ALT_NON_HOLDING_REGEX, (r["raw_entity_name"] or "").lower())]
    if junk:
        raise SystemExit("refusing: non-holding lines (ALT_NON_HOLDING_REGEX): "
                         + "; ".join(f"{r['ack_id']} {r['raw_entity_name']!r}" for r in junk[:10]))
    methods = sorted({r["classification_method"] for r in rows})
    bad = [m for m in methods if not re.search(ALT_OVERRIDE_ACK_SCOPED_REGEX, m)]
    if bad:
        raise SystemExit(f"refusing: methods {bad} are not ack-scoped ({ALT_OVERRIDE_ACK_SCOPED_REGEX})")
    acks = sorted({r["ack_id"] for r in rows})
    if a.acks_out:
        open(a.acks_out, "w").write("\n".join(acks) + "\n")

    glob = {(e or "", s or "") for e, s in run(
        f"SELECT DISTINCT lower(trim(raw_entity_name)), coalesce(lower(trim(raw_sponsor_name)), '') FROM {TABLE} "
        f"WHERE NOT regexp_like(coalesce(classification_method, ''), '{ALT_OVERRIDE_ACK_SCOPED_REGEX}')")}
    keep, seen, skipped_global, dup = [], set(), 0, 0
    for r in rows:
        k = key(r)
        if k in glob: skipped_global += 1; continue
        if (r["ack_id"], k) in seen: dup += 1; continue
        seen.add((r["ack_id"], k)); keep.append(r)
    amt = sum(float(r["plan_investment_amt"] or 0) for r in keep)
    print(f"[load_alt_overrides] {len(rows)} lines, {len(acks)} acks, methods {methods}")
    print(f"[load_alt_overrides] insert {len(keep)} override rows (${amt / 1e9:.2f}B); "
          f"skipped {skipped_global} already held by an all-filings override, {dup} repeat keys in one ack")
    if not a.apply:
        print("[load_alt_overrides] dry run -- pass --apply to write"); return

    run(f"DELETE FROM {TABLE} WHERE classification_method IN ({', '.join(lit(m) for m in methods)})")
    vals = []
    for r in keep:
        oid = r["classification_method"] + ":" + r["ack_id"] + ":" + hashlib.md5("|".join(key(r)).encode()).hexdigest()[:12]
        vals.append("(" + ", ".join([
            lit(oid), lit(r["ack_id"]), lit(r["raw_entity_name"]), lit(r["raw_sponsor_name"]),
            f"CAST({float(r['plan_investment_amt'] or 0):.2f} AS decimal(18,2))", lit(r["asset_sub_class"]),
            lit(r["validation_status"]), lit(r["asset_type"]), lit(r["classification_confidence"]),
            lit(r["classification_method"]), "true" if r["manual_review_required"].lower() == "true" else "false",
            "current_timestamp", lit(r["asset_class"]), "NULL", "NULL", "NULL"]) + ")")
    head = (f"INSERT INTO {TABLE} (override_id, ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt, "
            "asset_sub_class, validation_status, asset_type, classification_confidence, classification_method, "
            "manual_review_required, routed_at, asset_class, matched_manager_name, manager_match_confidence, "
            "manager_match_method) VALUES ")
    batch, n = [], 0
    for v in vals + [None]:
        if v is None or len(head) + sum(len(x) + 2 for x in batch) + len(v) > MAX_SQL:
            if batch:
                run(head + ",\n".join(batch)); n += len(batch); batch = []
            if v is None: break
        batch.append(v)
    got = run(f"SELECT count(*) FROM {TABLE} WHERE classification_method IN ({', '.join(lit(m) for m in methods)})")[0][0]
    print(f"[load_alt_overrides] inserted {n}; table now holds {got} rows for these methods")


if __name__ == "__main__":
    sys.exit(main())
