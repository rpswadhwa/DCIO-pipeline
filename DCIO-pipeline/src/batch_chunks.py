"""Chunked batch extraction support for run.sh (2026-11-02).

A full DOL release can be 60k+ PDFs (2026-11-02: 60,658 PDFs, ~79 GB). run.sh used to sync the
whole batch onto the box and run src.run_pipeline once over all of it. That cannot work at that size:
  - the root volume has ~7 GB free, so the sync alone fills the disk;
  - run_pipeline holds every PDF's rows in memory and writes nothing until the end, so the 48h SSM
    timeout (or an OOM) loses the entire run;
  - the 5500-extraction Step Function gives up polling after 25h.

This module splits a batch into ordered chunks so each chunk is fetched, extracted, written, and
deleted on its own, and a rerun resumes after the last finished chunk.

  plan   -- list the batch's PDFs in S3, look each ack_id up in plan_master, drop excluded plan types
            (Health & Welfare by default -- except filings whose certified JV + real estate line is
            >= CHUNK_EXCLUDE_KEEP_MIN_ALT, $100M by default; 2026-12-02), and write ordered chunk manifests:
              priority tier = DC/DB plans with assets >= CHUNK_PRIORITY_MIN_ASSETS, largest first
              rest tier     = everything else kept, largest first
  fetch  -- download one manifest's PDFs into a directory (emptied first).
  run    -- (2026-11-03) process a tier's chunks end to end; see run_tier().

  python3.11 -m src.batch_chunks plan  --batch-date 2026-11-02 --out data/chunks/2026-11-02
  python3.11 -m src.batch_chunks fetch --batch-date 2026-11-02 --manifest .../p0001.txt --dest data/inputs
  python3.11 -m src.batch_chunks run   --batch-date 2026-11-02 --chunk-dir data/chunks/2026-11-02 --tier priority
  python3.11 -m src.batch_chunks plan-gap --out data/chunks/gap --skip-from data/chunks/2026-11-02   (2026-11-16)
  python3.11 -m src.batch_chunks run   --chunk-dir data/chunks/gap --tier gap
"""
import argparse
import contextlib
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import awswrangler as wr
import boto3
import pandas as pd

BUCKET = "retirementinsights-bronze"
# The EC2 role cannot create Athena's default results bucket; same results location as apply_firm_parents.
S3_OUTPUT = os.environ.get("ATHENA_RESULTS", "s3://retirementinsights-silver/athena-results/")
WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "primary")
# (2026-12-02) An excluded plan type (Health & Welfare) is still extracted when its certified Schedule H
# joint venture + real estate line is at least this much. Retiree VEBAs (UAW GM $13.8B JV, Ford, Chrysler)
# hold large alternatives and were never read: 41 welfare filings / $39.6B of certified JV+RE.
EXCLUDE_KEEP_MIN_ALT = float(os.environ.get("CHUNK_EXCLUDE_KEEP_MIN_ALT", "100000000"))
ALT_CERT_SQL = """
SELECT CAST(ack_id AS varchar) ack_id,
       max(coalesce(try_cast(amt_joint_venture AS double), 0) + coalesce(try_cast(amt_real_estate AS double), 0)) altc
FROM default.plan_asset_allocation WHERE ack_id IS NOT NULL GROUP BY 1
"""
PRIORITY_PLAN_TYPES = {"401(k)", "403(b)", "Other DC Plan", "Other Defined Contribution",
                       "Hybrid (DB/DC)", "Defined Benefit"}


def batch_prefix(batch_date):
    return f"filings_5500_pdf/year={batch_date[:4]}/batch_date={batch_date}/"


def list_batch_acks(batch_date):
    s3 = boto3.client("s3")
    acks = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=batch_prefix(batch_date)):
        for obj in page.get("Contents", []):
            name = obj["Key"].rsplit("/", 1)[-1]
            if name.lower().endswith(".pdf"):
                acks.append(name[:-4])
    return acks


def plan(batch_date, out_dir, chunk_size, min_assets, exclude_types):
    acks = list_batch_acks(batch_date)
    print(f"[chunks] {len(acks)} PDFs in s3://{BUCKET}/{batch_prefix(batch_date)}")
    if not acks:
        return 0
    info = wr.athena.read_sql_query(
        "SELECT CAST(ack_id AS varchar) ack_id, plan_type, TRY_CAST(assets AS double) assets "
        "FROM default.plan_master WHERE ack_id IS NOT NULL",
        database="default", ctas_approach=False, s3_output=S3_OUTPUT, workgroup=WORKGROUP,
    ).drop_duplicates("ack_id").set_index("ack_id")
    altc = wr.athena.read_sql_query(ALT_CERT_SQL, database="default", ctas_approach=False, s3_output=S3_OUTPUT,
                                    workgroup=WORKGROUP).set_index("ack_id")["altc"]
    rows, excluded, kept = [], 0, 0
    for ack in acks:
        ptype = info["plan_type"].get(ack) if ack in info.index else None
        assets = info["assets"].get(ack) if ack in info.index else None
        assets = 0.0 if pd.isna(assets) else float(assets)
        if ptype in exclude_types:
            if float(altc.get(ack, 0) or 0) < EXCLUDE_KEEP_MIN_ALT:
                excluded += 1
                continue
            kept += 1
        tier = "p" if ptype in PRIORITY_PLAN_TYPES and assets >= min_assets else "r"
        rows.append((tier, -assets, ack))
    rows.sort()

    os.makedirs(out_dir, exist_ok=True)
    for old in os.listdir(out_dir):
        if old.endswith(".txt") and old[0] in "pr" and old[1:5].isdigit():
            os.remove(os.path.join(out_dir, old))
    counts = {}
    for tier in ("p", "r"):
        tier_acks = [a for t, _, a in rows if t == tier]
        for i in range(0, len(tier_acks), chunk_size):
            n = i // chunk_size + 1
            with open(os.path.join(out_dir, f"{tier}{n:04d}.txt"), "w") as fh:
                fh.write("\n".join(tier_acks[i:i + chunk_size]) + "\n")
        counts[tier] = len(tier_acks)
    print(f"[chunks] priority={counts['p']} rest={counts['r']} excluded({','.join(sorted(exclude_types))})={excluded} "
          f"kept-for-alts(JV+RE >= {EXCLUDE_KEEP_MIN_ALT:,.0f})={kept} "
          f"chunk_size={chunk_size} -> {out_dir}")
    return 0


# ---------------------------------------------------------------------------------------------
# plan-gap (2026-11-16)
#
# Orders filings by how many certified dollars we have NOT captured, across every release folder,
# instead of by plan size within one folder. Gap per filing (latest filing per plan = plan_master):
#   certified mutual funds (amt_mutual_funds) + certified alternatives (amt_joint_venture +
#   amt_real_estate)  minus  plan_mf_history_v3 sum  minus  plan_alternatives_history sum.
# Total assets minus staging is NOT the gap: it counts company stock and CITs (CITs come from Sch D).
#
#   --scope never-run : filings with no rows in plan_holdings_staging (default)
#           retry-unstaged : filings an earlier chunk run (--skip-from dirs) finished that still have
#                       no staging rows -- rerun after a fix for filings that landed nothing
#           short-blank : short filings with >= $5M of blank-asset_type staged rows (heading fix)
#           short     : filings that have staging rows but are still short -- rerun these only after
#                       the parser fix that applies to them is deployed; the regression guard keeps
#                       stored rows if a rerun comes out worse
#           all       : both
#   --skip-from DIR   : leave out filings an earlier chunk run already attempted (DIR/done/acks/*.txt
#                       and DIR/quarantine.tsv), e.g. priority filings that ran but landed nothing.
#
# Writes g####.txt manifests (largest gap first) plus keys.tsv (ack -> S3 key), so `run --tier gap`
# fetches each PDF from whichever batch_date folder holds it. gap_plan.tsv lists the full queue.
# ---------------------------------------------------------------------------------------------

GAP_SQL = """
WITH pm AS (SELECT CAST(ack_id AS varchar) ack_id, max(plan_type) plan_type FROM default.plan_master
            WHERE ack_id IS NOT NULL GROUP BY 1),
p AS (SELECT CAST(a.ack_id AS varchar) ack_id,
             max(coalesce(try_cast(amt_mutual_funds AS double), 0)) mfc,
             max(coalesce(try_cast(amt_joint_venture AS double), 0) + coalesce(try_cast(amt_real_estate AS double), 0)) altc
      FROM default.plan_asset_allocation a JOIN pm ON pm.ack_id = CAST(a.ack_id AS varchar) GROUP BY 1),
m AS (SELECT CAST(ack_id AS varchar) ack_id, sum(try_cast(plan_investment_amt AS double)) v
      FROM default.plan_mf_history_v3 GROUP BY 1),
l AS (SELECT CAST(ack_id AS varchar) ack_id, sum(try_cast(plan_investment_amt AS double)) v
      FROM default.plan_alternatives_history GROUP BY 1),
s AS (SELECT CAST(ack_id AS varchar) ack_id,
             coalesce(sum(CASE WHEN coalesce(trim(asset_type), '') = ''
                               THEN try_cast(plan_investment_amt AS double) END), 0) blank_amt
      FROM default.plan_holdings_staging GROUP BY 1)
SELECT p.ack_id, pm.plan_type, p.altc,
       greatest(p.mfc - coalesce(m.v, 0), 0) + greatest(p.altc - coalesce(l.v, 0), 0) gap,
       s.ack_id IS NOT NULL staged, coalesce(s.blank_amt, 0) blank_amt
FROM p JOIN pm ON pm.ack_id = p.ack_id
LEFT JOIN m ON m.ack_id = p.ack_id LEFT JOIN l ON l.ack_id = p.ack_id LEFT JOIN s ON s.ack_id = p.ack_id
WHERE greatest(p.mfc - coalesce(m.v, 0), 0) + greatest(p.altc - coalesce(l.v, 0), 0) >= {min_gap}
"""


def list_all_pdf_keys():
    """ack -> S3 key for every filing PDF in every batch_date folder (latest folder wins on repeats)."""
    s3 = boto3.client("s3")
    keys = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="filings_5500_pdf/"):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            name = key.rsplit("/", 1)[-1]
            if name.lower().endswith(".pdf") and "batch_date=" in key:
                ack = name[:-4]
                if ack not in keys or key > keys[ack]:
                    keys[ack] = key
    return keys


def _attempted(chunk_dirs):
    seen = set()
    for d in chunk_dirs:
        acks_dir = os.path.join(d, "done", "acks")
        if os.path.isdir(acks_dir):
            for f in os.listdir(acks_dir):
                seen.update(_read_lines(os.path.join(acks_dir, f)))
        seen.update(_quarantined(d))
    return seen


def plan_gap(out_dir, chunk_size, min_gap, scope, exclude_types, skip_from, acks_file=None):
    df = wr.athena.read_sql_query(GAP_SQL.format(min_gap=float(min_gap)), database="default", ctas_approach=False,
                                  s3_output=S3_OUTPUT, workgroup=WORKGROUP)
    print(f"[gap] {len(df)} filings with gap >= {min_gap:,.0f}")
    # (2026-12-02) excluded types stay in when their certified JV + real estate >= EXCLUDE_KEEP_MIN_ALT
    excl = df["plan_type"].isin(exclude_types) & (df["altc"].astype(float) < EXCLUDE_KEEP_MIN_ALT)
    print(f"[gap] excluded {int(excl.sum())} ({','.join(sorted(exclude_types))}); kept "
          f"{int((df['plan_type'].isin(exclude_types) & ~excl).sum())} of those types with JV+RE >= "
          f"{EXCLUDE_KEEP_MIN_ALT:,.0f}")
    df = df[~excl]
    if acks_file:
        # (2026-11-24) Re-run exactly the filings a parser fix targets (e.g. the 15 glyph-marker
        # filings). They were all attempted before the fix, so the skip list does not apply.
        wanted = set(_read_lines(acks_file))
        df = df[df["ack_id"].isin(wanted)]
        missing = wanted - set(df["ack_id"])
        print(f"[gap] --acks-file: {len(df)} of {len(wanted)} listed filings queued"
              + (f"; not in the gap list (closed or below --min-gap): {sorted(missing)}" if missing else ""))
        skip_from = []
    if scope == "never-run":
        df = df[~df["staged"].astype(bool)]
    elif scope == "short":
        df = df[df["staged"].astype(bool)]
    elif scope == "short-blank":
        # (2026-11-18) Short filings whose staged rows carry >= $5M with a blank asset_type -- the
        # rows the section-heading carry in text_extract (ffb723a7) types. Rerun after that fix.
        df = df[df["staged"].astype(bool) & (df["blank_amt"].astype(float) >= 5_000_000)]
        skip_from = []  # every one of these was attempted before the fix; that is why they are queued
    if scope == "retry-unstaged":
        # (2026-11-16) After a parser fix for filings that landed nothing (unreadable-page fallback):
        # requeue filings an earlier chunk run finished (done/acks, quarantined left out) that still
        # have no staging rows. The --skip-from dirs are the pool to retry, not a skip list.
        done = set()
        for d in skip_from:
            acks_dir = os.path.join(d, "done", "acks")
            if os.path.isdir(acks_dir):
                for f in os.listdir(acks_dir):
                    done.update(_read_lines(os.path.join(acks_dir, f)))
        df = df[~df["staged"].astype(bool) & df["ack_id"].isin(done)]
        skip_from = []
    skip = _attempted(skip_from)
    n_skip = int(df["ack_id"].isin(skip).sum())
    df = df[~df["ack_id"].isin(skip)]
    keys = list_all_pdf_keys()
    has_pdf = df["ack_id"].isin(keys.keys())
    no_pdf = df[~has_pdf]
    df = df[has_pdf].sort_values("gap", ascending=False)
    print(f"[gap] scope={scope}: {len(df)} to queue (${df['gap'].sum() / 1e9:,.1f}B); skipped {n_skip} already "
          f"attempted; {len(no_pdf)} with no PDF in S3 (${no_pdf['gap'].sum() / 1e9:,.1f}B)")

    os.makedirs(out_dir, exist_ok=True)
    for old in os.listdir(out_dir):
        if old.endswith(".txt") and old[0] == "g" and old[1:5].isdigit():
            os.remove(os.path.join(out_dir, old))
    acks = df["ack_id"].tolist()
    for i in range(0, len(acks), chunk_size):
        with open(os.path.join(out_dir, f"g{i // chunk_size + 1:04d}.txt"), "w") as fh:
            fh.write("\n".join(acks[i:i + chunk_size]) + "\n")
    with open(os.path.join(out_dir, "keys.tsv"), "w") as fh:
        fh.writelines(f"{a}\t{keys[a]}\n" for a in acks)
    with open(os.path.join(out_dir, "gap_plan.tsv"), "w") as fh:
        fh.write("ack_id\tplan_type\tgap\tbatch_folder\n")
        for r in df.itertuples():
            folder = keys[r.ack_id].split("batch_date=")[1].split("/")[0]
            fh.write(f"{r.ack_id}\t{r.plan_type}\t{r.gap:.0f}\t{folder}\n")
    print(f"[gap] {(len(acks) + chunk_size - 1) // chunk_size} chunks of {chunk_size} -> {out_dir}")
    return 0


def _load_keys(chunk_dir):
    path = os.path.join(chunk_dir, "keys.tsv")
    return dict(line.split("\t", 1) for line in _read_lines(path)) if os.path.exists(path) else None


def fetch(batch_date, manifest, dest, keys=None):
    """keys: ack -> S3 key (plan-gap queues span batch_date folders); else batch_date's folder."""
    with open(manifest) as fh:
        acks = [line.strip() for line in fh if line.strip()]
    shutil.rmtree(dest, ignore_errors=True)
    os.makedirs(dest, exist_ok=True)
    s3 = boto3.client("s3")
    prefix = batch_prefix(batch_date) if batch_date else None

    def get(ack):
        try:
            key = keys[ack] if keys and ack in keys else f"{prefix}{ack}.pdf"
            s3.download_file(BUCKET, key, os.path.join(dest, f"{ack}.pdf"))
            return True
        except Exception as exc:
            print(f"[chunks] fetch failed {ack}: {exc}", file=sys.stderr)
            return False

    with ThreadPoolExecutor(max_workers=16) as pool:
        ok = sum(pool.map(get, acks))
    print(f"[chunks] fetched {ok}/{len(acks)} PDFs from {os.path.basename(manifest)} -> {dest}")
    return 0 if ok else 1


# ---------------------------------------------------------------------------------------------
# run (2026-11-03)
#
# The first chunk-mode run (one run_pipeline per 500-filing chunk) was OOM-killed after 2.5h on
# p0001: run_pipeline keeps every page of every filing in memory and writes nothing until the end,
# and some master-trust filings alone peak above 20 GB (Altria, 360 pages). So:
#   - each chunk is split into micro-batches (default 25 filings); each is one run_pipeline process
#     that writes its own results, so a crash loses at most one micro-batch;
#   - a watchdog kills a process whose memory (whole process group) passes its cap, or that runs
#     past its time limit;
#   - micro-batches extract in parallel (default 3 workers, own input/output dirs); the table
#     writes (run_pipeline steps 9-13) take turns via PIPELINE_WRITE_LOCK;
#   - a failed micro-batch is retried one filing at a time, alone on the box, with a bigger cap;
#     a filing that still fails goes to <chunk-dir>/quarantine.tsv for review and is skipped on
#     reruns (delete its line to retry it);
#   - finished filings are recorded in done/acks/<chunk>.txt, so a rerun resumes mid-chunk;
#   - per chunk, classification + cross-table dedup run once over the chunk's finished filings.
# Re-running a filing is safe: the validator deletes and re-inserts by ack_id.
# ---------------------------------------------------------------------------------------------

_print_lock = threading.Lock()


def _log(msg):
    with _print_lock:
        print(f"{datetime.now(timezone.utc):%H:%M:%SZ} {msg}", flush=True)


def _group_rss_bytes(pgid):
    """Resident memory of every live process in process group pgid (Linux /proc)."""
    page = os.sysconf("SC_PAGE_SIZE")
    total = 0
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            with open(f"/proc/{pid}/stat") as fh:
                fields = fh.read().rsplit(")", 1)[1].split()
            if int(fields[2]) != pgid:  # fields[0]=state, [1]=ppid, [2]=pgrp
                continue
            with open(f"/proc/{pid}/statm") as fh:
                total += int(fh.read().split()[1]) * page
        except (OSError, IndexError, ValueError):
            continue
    return total


@contextlib.contextmanager
def _write_locked(write_lock):
    """Hold the same exclusive lock run_pipeline takes for its table writes (steps 9-13), so chunk-end
    steps running alongside the next chunk's batches never write a table at the same time as one."""
    if not write_lock:
        yield
        return
    import fcntl
    with open(write_lock, "a") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh, fcntl.LOCK_UN)


def _write_phase_started(log_path, offset):
    """True once this attempt's run_pipeline has logged that it is waiting for (or holds) the write lock."""
    try:
        with open(log_path, "rb") as fh:
            fh.seek(offset)
            return b"[WRITE LOCK] waiting" in fh.read()
    except OSError:
        return False


def _run_capped(cmd, env, log_path, mem_bytes, timeout_s):
    """Run cmd in its own process group; kill the group past mem_bytes or timeout_s.
    Returns (status, detail): status is ok | failed | oom | timeout.

    timeout_s covers extraction only (2026-11-04). Once run_pipeline reaches the write lock, the
    time it spends queued behind other batches and writing the tables no longer counts: with 3
    workers sharing one lock, batches that had finished extracting were killed for waiting, and
    one was killed mid-way through its STEP 10 table writes. Past that point only a much longer
    write-phase limit (CHUNK_WRITE_TIMEOUT_MIN, a hang guard) applies."""
    start = time.time()
    peak = 0
    log_offset = os.path.getsize(log_path) if os.path.exists(log_path) else 0  # logs are appended across reruns
    write_timeout_s = float(os.getenv("CHUNK_WRITE_TIMEOUT_MIN", "360")) * 60
    write_start = None
    with open(log_path, "ab") as log:
        proc = subprocess.Popen(cmd, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        status = None
        while proc.poll() is None:
            rss = _group_rss_bytes(proc.pid)
            peak = max(peak, rss)
            if write_start is None and _write_phase_started(log_path, log_offset):
                write_start = time.time()
            if rss > mem_bytes:
                status = "oom"
            elif write_start is None and time.time() - start > timeout_s:
                status = "timeout"
            elif write_start is not None and time.time() - write_start > write_timeout_s:
                status = "timeout"
            if status:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait()
                break
            time.sleep(3)
    detail = f"exit={proc.returncode} peak={peak / 2**30:.1f}G {int(time.time() - start)}s"
    if status:
        return status, detail
    return ("ok" if proc.returncode == 0 else "failed"), detail


def _read_lines(path):
    if not os.path.exists(path):
        return []
    with open(path) as fh:
        return [line.strip() for line in fh if line.strip() and not line.lstrip().startswith("#")]


def _append_lines(path, lines):
    with _print_lock:
        with open(path, "a") as fh:
            fh.writelines(f"{line}\n" for line in lines)


def _quarantined(chunk_dir):
    return {line.split("\t")[0] for line in _read_lines(os.path.join(chunk_dir, "quarantine.tsv"))}


def _drop_non_pdfs(inputs):
    """Remove fetched files that aren't PDFs (e.g. an EFAST HTML error page saved as .pdf);
    return their acks. One of these crashed run_pipeline and failed its whole batch."""
    bad = []
    for fname in sorted(os.listdir(inputs)):
        path = os.path.join(inputs, fname)
        with open(path, "rb") as fh:
            head = fh.read(1024)
        if b"%PDF-" not in head:
            os.remove(path)
            bad.append(fname.rsplit(".", 1)[0])
    return bad


def _pipeline_attempt(batch_date, acks, work_dir, log_path, mem_bytes, timeout_s, write_lock, not_pdf,
                      alt_defer_file=None, keys=None):
    """Fetch acks into work_dir/inputs and run run_pipeline on just them. Acks whose file isn't a
    PDF are left out of the run and appended to not_pdf for the caller to quarantine.
    alt_defer_file: the batch queues its filings there instead of routing alternatives itself
    (ALT_ROUTE_DEFER_FILE; _post_chunk routes them)."""
    inputs = os.path.join(work_dir, "inputs")
    outputs = os.path.join(work_dir, "outputs")
    manifest = os.path.join(work_dir, "acks.txt")
    shutil.rmtree(outputs, ignore_errors=True)
    os.makedirs(outputs, exist_ok=True)
    with open(manifest, "w") as fh:
        fh.write("\n".join(acks) + "\n")
    if fetch(batch_date, manifest, inputs, keys) != 0:
        return "fetch_failed", "no PDFs fetched"
    not_pdf.extend(_drop_non_pdfs(inputs))
    if not os.listdir(inputs):
        shutil.rmtree(inputs, ignore_errors=True)
        return "ok", "no readable PDFs left"
    env = {**os.environ, "INPUT_DIR": inputs, "OUTPUT_DIR": outputs, "SYNC_S3_INPUTS": "0",
           "PIPELINE_WRITE_LOCK": write_lock, "PYTHONUNBUFFERED": "1"}
    if alt_defer_file:
        env["ALT_ROUTE_DEFER_FILE"] = alt_defer_file
    # Batch-scoped writes (2026-11-05): one staging/MF DELETE per batch instead of per filing,
    # and the MF class copy + mapping backfill limited to the batch's own filings --
    # _post_chunk runs the whole-table pass once. CHUNK_BATCH_SCOPED=0 restores both.
    if os.getenv("CHUNK_BATCH_SCOPED", "1") != "0":
        env["WRITE_BATCH_DELETE"] = "1"
        env["ENRICH_MF_BATCH_SCOPED"] = "1"
    cmd = os.environ.get("BATCH_CHUNKS_PIPELINE_CMD", f"{sys.executable} -m src.run_pipeline").split()
    try:
        return _run_capped(cmd, env, log_path, mem_bytes, timeout_s)
    finally:
        shutil.rmtree(inputs, ignore_errors=True)


def _alt_defer_path(chunk_dir, chunk):
    """Filings a chunk's batches queued for alternatives routing (None when CHUNK_DEFER_ALT=0)."""
    if os.getenv("CHUNK_DEFER_ALT", "1") == "0":
        return None
    os.makedirs(os.path.join(chunk_dir, "alt_pending"), exist_ok=True)
    return os.path.abspath(os.path.join(chunk_dir, "alt_pending", f"{chunk}.txt"))


def _route_chunk_alternatives(chunk, chunk_dir, write_lock=None):
    """Alternatives routing the chunk's batches deferred (ALT_ROUTE_DEFER_FILE): exactly the filings
    each batch's validation would have routed itself, all at once.

    The router query takes ~4 min to plan however few filings it covers (2026-11-05: 45 runs at
    10 filings each, 185-245s planning of ~300s), so it runs here CHUNK_ALT_ROUTE_GROUP filings per
    query instead of once per batch under the write lock. Each group is its own router run holding
    the write lock (2026-11-05), so the next chunk's batches can write between groups. A failed group
    is retried at the router's old size of 25; filings still failing go to alt_route_failed.txt for a
    manual `python -m src.route_alternatives_acks --ack-file ...`."""
    ack_file = _alt_defer_path(chunk_dir, chunk)
    acks = list(dict.fromkeys(_read_lines(ack_file))) if ack_file and os.path.exists(ack_file) else []
    if not acks:
        return
    group = int(os.getenv("CHUNK_ALT_ROUTE_GROUP", "50"))
    start = time.time()
    _log(f"[CHUNK {chunk}] alternatives routing ({len(acks)} filings, {group} per query)")
    failed = []
    for gi in range(0, len(acks), group):
        part = acks[gi:gi + group]
        part_file = f"{ack_file[:-4]}.g{gi // group + 1:03d}.txt"
        with open(part_file, "w") as fh:
            fh.write("".join(f"{a}" + chr(10) for a in part))
        for size in (str(group), "25"):
            with _write_locked(write_lock):
                rc = subprocess.run([sys.executable, "-m", "src.route_alternatives_acks", "--ack-file", part_file],
                                    env={**os.environ, "ALT_ROUTE_CHUNK_SIZE": size}).returncode
            if rc == 0:
                break
            _log(f"!!! WARNING: [CHUNK {chunk}] alternatives routing failed for {part_file} "
                 f"(exit {rc}, {size} per query)")
        else:
            failed.extend(part)
    if not failed:
        _log(f"[CHUNK {chunk}] alternatives routing ok in {int(time.time() - start)}s")
        return
    failed_path = os.path.join(chunk_dir, "alt_route_failed.txt")
    _append_lines(failed_path, failed)
    _log(f"!!! [CHUNK {chunk}] alternatives NOT routed for {len(failed)} filings -- listed in {failed_path}; "
         f"rerun: python -m src.route_alternatives_acks --ack-file <file of those acks>")


def _post_chunk(chunk, acks, chunk_dir, write_lock=None):
    """Deferred alternatives routing, whole-table MF class pass, classification + cross-table dedup,
    scoped to the chunk's finished filings. Each step holds the write lock (see run_tier)."""
    _route_chunk_alternatives(chunk, chunk_dir, write_lock)
    if not acks:
        return
    if os.getenv("CHUNK_BATCH_SCOPED", "1") != "0" and os.getenv("ENRICH_MF_ENABLED", "1") != "0":
        _log(f"[CHUNK {chunk}] MF class copy + mapping backfill (whole table)")
        with _write_locked(write_lock):
            rc = subprocess.run([sys.executable, "-m", "src.mf_mapping_enrichment"]).returncode
        if rc != 0:
            _log(f"!!! WARNING: [CHUNK {chunk}] MF whole-table pass failed (exit {rc}) -- "
                 f"rerun: python -m src.mf_mapping_enrichment")
    ack_file = os.path.join(chunk_dir, "done", "acks", f"{chunk}.txt")
    _log(f"[CHUNK {chunk}] classification ({len(acks)} filings)")
    with _write_locked(write_lock):
        rc = subprocess.run([sys.executable, "run_classification.py"],
                            env={**os.environ, "ACK_IDS": ",".join(acks)}).returncode
    if rc != 0:
        _log(f"!!! WARNING: [CHUNK {chunk}] classification failed (exit {rc}) -- the end-of-run sweep retries")
    _log(f"[CHUNK {chunk}] cross-table dedup")
    with _write_locked(write_lock):
        rc = subprocess.run([sys.executable, "-m", "src.dedup_alt_holdings", "--ack-file", ack_file,
                             "--apply"]).returncode
    if rc != 0:
        _log(f"!!! WARNING: [CHUNK {chunk}] dedup_alt_holdings failed (exit {rc}) -- rerun it by hand for {ack_file}")


def _quarantine_not_pdf(chunk, acks, not_pdf, quarantine_path):
    """Quarantine acks whose fetched file wasn't a PDF; return the rest of acks."""
    for ack in not_pdf:
        _append_lines(quarantine_path, [f"{ack}\t{chunk}\tnot_a_pdf\tfetched file is not a PDF -- re-download it"
                                        f"\t{datetime.now(timezone.utc):%FT%TZ}"])
        _log(f"!!! [CHUNK {chunk}] {ack} is not a PDF -- QUARANTINED (see {quarantine_path})")
    return [a for a in acks if a not in not_pdf]


def run_tier(batch_date, chunk_dir, tier, workers, micro, priority_micro, retry_micro, mem_gb, solo_mem_gb,
             timeout_min, solo_timeout_min):
    pattern = {"priority": "p", "rest": "r", "all": "pr", "gap": "g"}[tier]
    keys = _load_keys(chunk_dir)  # plan-gap: per-filing S3 key across batch_date folders
    if tier == "gap" and not keys:
        raise SystemExit(f"--tier gap needs {chunk_dir}/keys.tsv -- run plan-gap first")
    manifests = sorted(f for f in os.listdir(chunk_dir)
                       if f.endswith(".txt") and f[0] in pattern and f[1:5].isdigit())
    os.makedirs(os.path.join(chunk_dir, "done", "acks"), exist_ok=True)
    log_dir = os.path.join(chunk_dir, "logs")
    os.makedirs(log_dir, exist_ok=True)
    write_lock = os.path.abspath(os.path.join(chunk_dir, ".write.lock"))
    work_root = os.path.abspath(os.path.join("data", "work"))
    quarantine_path = os.path.join(chunk_dir, "quarantine.tsv")
    gib = 2**30
    # (2026-11-05) A chunk's end steps (_post_chunk, ~1h20m on a priority chunk) run on a background
    # thread while the next chunk's batches extract; every end step holds the write lock, so table
    # writes stay one at a time. One chunk end at a time; CHUNK_OVERLAP_POST=0 runs them inline.
    overlap = os.getenv("CHUNK_OVERLAP_POST", "1") != "0"
    post = {"thread": None}

    def finish_chunk(chunk, all_acks, finished, chunk_start):
        try:
            _post_chunk(chunk, [a for a in all_acks if a in finished], chunk_dir, write_lock)
        except Exception as exc:  # noqa: BLE001 - no .ok, so a rerun repeats the chunk end
            _log(f"!!! [CHUNK {chunk}] chunk-end steps crashed: {exc!r} -- no .ok written; a rerun repeats them")
            return
        open(os.path.join(chunk_dir, "done", f"{chunk}.ok"), "w").close()
        n_done = len([f for f in os.listdir(os.path.join(chunk_dir, "done")) if f.endswith(".ok")])
        n_held = len(_quarantined(chunk_dir) & set(all_acks))
        _log(f"[CHUNK {chunk}] done in {int(time.time() - chunk_start)}s: {len(finished & set(all_acks))} ok, "
             f"{n_held} quarantined; {n_done} chunks done in total")

    def wait_post():
        if post["thread"]:
            post["thread"].join()
            post["thread"] = None

    for name in manifests:
        chunk = name[:-4]
        if os.path.exists(os.path.join(chunk_dir, "done", f"{chunk}.ok")):
            _log(f"[CHUNK {chunk}] already done, skipping")
            continue
        chunk_start = time.time()
        all_acks = _read_lines(os.path.join(chunk_dir, name))
        done_path = os.path.join(chunk_dir, "done", "acks", f"{chunk}.txt")
        finished = set(_read_lines(done_path))
        held = _quarantined(chunk_dir)
        todo = [a for a in all_acks if a not in finished and a not in held]
        _log(f"[CHUNK {chunk}] start: {len(all_acks)} filings ({len(finished)} already done, "
             f"{len(held & set(all_acks))} quarantined, {len(todo)} to run)")
        # (2026-11-03) run_pipeline holds every filing's pages until it writes, so memory grows with the
        # batch: on the largest-plan chunk 3 of the first 4 batches of 25 hit the cap and all 75 filings
        # went to the serial one-by-one lane. A failed batch is now split into batches of retry_micro and
        # run again in parallel at the same cap; only filings failing there go one by one.
        retry = []

        def run_pass(batches, tag, fallback):
            def run_batch(job):
                idx, acks = job
                slot = threading.current_thread().name.rsplit("_", 1)[-1]
                work_dir = os.path.join(work_root, f"w{slot}")
                log_path = os.path.join(log_dir, f"{chunk}_{tag}{idx:03d}.log")
                not_pdf = []
                status, detail = _pipeline_attempt(batch_date, acks, work_dir, log_path,
                                                   mem_gb * gib, timeout_min * 60, write_lock, not_pdf,
                                                   _alt_defer_path(chunk_dir, chunk), keys)
                acks = _quarantine_not_pdf(chunk, acks, not_pdf, quarantine_path)
                if status == "ok":
                    _append_lines(done_path, acks)
                    _log(f"[CHUNK {chunk}] {tag}{idx:03d} ok: {len(acks)} filings, {detail}")
                else:
                    smaller = tag == "m" and len(acks) > retry_micro > 1
                    (fallback if smaller else retry).extend(acks)
                    _log(f"!!! [CHUNK {chunk}] {tag}{idx:03d} {status}: {detail} -- {len(acks)} filings retried "
                         + ("in smaller batches" if smaller else "one by one"))

            with ThreadPoolExecutor(max_workers=workers) as pool:
                list(pool.map(run_batch, list(enumerate(batches, 1))))

        # priority chunks hold the largest plans (master trusts, hundreds of pages each), so smaller batches
        # gap chunks lead with the largest under-captured filings (big trusts), so they get the small size too
        size = priority_micro if chunk[0] in "pg" else micro
        split = []
        run_pass([todo[i:i + size] for i in range(0, len(todo), size)], "m", split)
        if split:
            run_pass([split[i:i + retry_micro] for i in range(0, len(split), retry_micro)], "s", retry)

        for ack in retry:
            log_path = os.path.join(log_dir, f"{chunk}_solo_{ack}.log")
            not_pdf = []
            status, detail = _pipeline_attempt(batch_date, [ack], os.path.join(work_root, "solo"), log_path,
                                               solo_mem_gb * gib, solo_timeout_min * 60, write_lock, not_pdf,
                                               _alt_defer_path(chunk_dir, chunk), keys)
            if not _quarantine_not_pdf(chunk, [ack], not_pdf, quarantine_path):
                continue
            if status == "ok":
                _append_lines(done_path, [ack])
                _log(f"[CHUNK {chunk}] solo {ack} ok: {detail}")
            else:
                _append_lines(quarantine_path, [f"{ack}\t{chunk}\t{status}\t{detail}\t{datetime.now(timezone.utc):%FT%TZ}"])
                _log(f"!!! [CHUNK {chunk}] solo {ack} {status}: {detail} -- QUARANTINED (see {quarantine_path})")

        finished = set(_read_lines(done_path))
        wait_post()
        _log(f"[CHUNK {chunk}] extraction finished; chunk-end steps start" + (" in the background" if overlap else ""))
        post["thread"] = threading.Thread(target=finish_chunk, args=(chunk, all_acks, finished, chunk_start),
                                          name=f"post-{chunk}")
        post["thread"].start()
        if not overlap:
            wait_post()
    wait_post()
    shutil.rmtree(work_root, ignore_errors=True)
    return 0


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--batch-date", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--chunk-size", type=int, default=int(os.getenv("CHUNK_SIZE", "500")))
    p.add_argument("--min-assets", type=float, default=float(os.getenv("CHUNK_PRIORITY_MIN_ASSETS", "100000000")))
    p.add_argument("--exclude-types", default=os.getenv("CHUNK_EXCLUDE_PLAN_TYPES", "Health & Welfare"))
    g = sub.add_parser("plan-gap")
    g.add_argument("--out", required=True)
    g.add_argument("--chunk-size", type=int, default=int(os.getenv("CHUNK_SIZE", "500")))
    g.add_argument("--min-gap", type=float, default=float(os.getenv("CHUNK_MIN_GAP", "50000000")))
    g.add_argument("--scope", choices=["never-run", "short", "short-blank", "all", "retry-unstaged"], default="never-run")
    g.add_argument("--exclude-types", default=os.getenv("CHUNK_EXCLUDE_PLAN_TYPES", "Health & Welfare"))
    g.add_argument("--skip-from", action="append", default=[], help="chunk dir whose attempted filings to leave out")
    g.add_argument("--acks-file", default=os.getenv("CHUNK_GAP_ACKS") or None,
                   help="only queue these ack_ids (one per line); ignores --skip-from")
    f = sub.add_parser("fetch")
    f.add_argument("--batch-date", required=True)
    f.add_argument("--manifest", required=True)
    f.add_argument("--dest", required=True)
    r = sub.add_parser("run")
    r.add_argument("--batch-date", default=None, help="not needed for --tier gap (keys.tsv has each S3 key)")
    r.add_argument("--chunk-dir", required=True)
    r.add_argument("--tier", choices=["priority", "rest", "all", "gap"], default="priority")
    r.add_argument("--workers", type=int, default=int(os.getenv("CHUNK_WORKERS", "3")))
    r.add_argument("--micro", type=int, default=int(os.getenv("CHUNK_MICRO", "25")))
    r.add_argument("--priority-micro", type=int, default=int(os.getenv("CHUNK_PRIORITY_MICRO", "10")))
    r.add_argument("--retry-micro", type=int, default=int(os.getenv("CHUNK_RETRY_MICRO", "5")))
    r.add_argument("--mem-gb", type=float, default=float(os.getenv("CHUNK_MEM_GB", "8")))
    r.add_argument("--solo-mem-gb", type=float, default=float(os.getenv("CHUNK_SOLO_MEM_GB", "24")))
    r.add_argument("--timeout-min", type=float, default=float(os.getenv("CHUNK_TIMEOUT_MIN", "120")))
    r.add_argument("--solo-timeout-min", type=float, default=float(os.getenv("CHUNK_SOLO_TIMEOUT_MIN", "90")))
    a = ap.parse_args()
    if a.cmd == "plan":
        excl = {t.strip() for t in a.exclude_types.split(",") if t.strip()}
        return plan(a.batch_date, a.out, a.chunk_size, a.min_assets, excl)
    if a.cmd == "plan-gap":
        excl = {t.strip() for t in a.exclude_types.split(",") if t.strip()}
        return plan_gap(a.out, a.chunk_size, a.min_gap, a.scope, excl, a.skip_from, a.acks_file)
    if a.cmd == "run":
        if a.tier != "gap" and not a.batch_date:
            ap.error("--batch-date is required unless --tier gap")
        return run_tier(a.batch_date, a.chunk_dir, a.tier, a.workers, a.micro, a.priority_micro, a.retry_micro,
                        a.mem_gb, a.solo_mem_gb, a.timeout_min, a.solo_timeout_min)
    return fetch(a.batch_date, a.manifest, a.dest)


if __name__ == "__main__":
    sys.exit(main())
