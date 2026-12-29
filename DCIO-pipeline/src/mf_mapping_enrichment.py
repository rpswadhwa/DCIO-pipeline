"""
mf_mapping_enrichment.py
~~~~~~~~~~~~~~~~~~~~~~~~~
Copies asset_class and asset_sub_class (and, for ticker-only names, the SEC fund name + ticker) from the
mapping table into the MF table,
then backfills any unmapped MF raw_entity_name into the mapping table with
PENDING_AI placeholders.

Intended for Athena over Iceberg tables.
"""
from typing import List, Optional


def _run_athena(sql: str, database: str, workgroup: str, s3_output: str) -> None:
    import awswrangler as wr

    qid = wr.athena.start_query_execution(
        sql=sql,
        database=database,
        workgroup=workgroup,
        s3_output=s3_output,
    )
    wr.athena.wait_query(query_execution_id=qid)


def _ack_filter(ack_ids, alias="m"):
    """AND-clause limiting {alias} to ack_ids ('' = whole table)."""
    if ack_ids is None:
        return ""
    ids = ", ".join("'" + str(a).replace("'", "''") + "'" for a in ack_ids)
    col = f"{alias}.ack_id" if alias else "ack_id"
    return f" AND {col} IN ({ids})"


# (2026-12-29) Display name: the monthly sec-fund-plan-output job puts the SEC fund name (+ share class) in
# mapping.canonical_fund_name for names matched to one SEC fund by ticker / family+name, with canonical_name_source
# (sec_ticker | sec_name) and canonical_ticker. Each load copies them to display_fund_name / name_source / fund_ticker;
# every other name shows the filed name (name_source 'filed'). raw_entity_name (as filed) is never changed.
DISPLAY_SET = (
    "display_fund_name = coalesce(f.sec_name, trim(m.raw_entity_name)),\n"
    "          name_source = CASE WHEN f.sec_name IS NOT NULL THEN coalesce(f.sec_src, 'sec_name') ELSE 'filed' END,\n"
    "          fund_ticker = CASE WHEN f.sec_name IS NOT NULL THEN f.sec_ticker ELSE m.fund_ticker END"
)
DISPLAY_DIFFERS = (
    "m.display_fund_name IS DISTINCT FROM coalesce(f.sec_name, trim(m.raw_entity_name)) OR "
    "m.name_source IS DISTINCT FROM CASE WHEN f.sec_name IS NOT NULL THEN coalesce(f.sec_src, 'sec_name') ELSE 'filed' END"
)


# Built monthly by core-data-platform sec-fund-plan-output (fill_display_names); k = upper(trim(name)), iss = ISSUER.
PAIR_TABLE = "fund_display_name_pair"
ISSUER_EXPR = "coalesce(nullif(trim(m.normalized_sponsor_name), ''), nullif(trim(m.raw_sponsor_name), ''), '')"


def pair_merge_sql(mf_db: str, mf_table: str, pair_db: str, scope: str = "") -> str:
    """MERGE display_fund_name / name_source / fund_ticker from the (name, issuer) pair table."""
    new_name = "coalesce(p.nm, trim(m.raw_entity_name))"
    new_tk = "CASE WHEN p.nm IS NOT NULL THEN p.tk ELSE m.fund_ticker END"
    return f"""
        MERGE INTO {mf_db}.{mf_table} AS m
        USING {pair_db}.{PAIR_TABLE} p
        ON upper(trim(m.raw_entity_name)) = p.k AND {ISSUER_EXPR} = p.iss
        WHEN MATCHED AND (
          m.display_fund_name IS DISTINCT FROM {new_name} OR m.name_source IS DISTINCT FROM p.src
          OR m.fund_ticker IS DISTINCT FROM {new_tk}
        ){scope} THEN UPDATE SET
          display_fund_name = {new_name},
          name_source = p.src,
          fund_ticker = {new_tk}
        """


def enrich_mf_classes(
    *,
    mf_db: str,
    mf_table: str,
    mapping_db: str,
    mapping_table: str,
    workgroup: str,
    s3_staging: str,
    overwrite_existing: bool = False,
    ack_ids: Optional[List[str]] = None,
) -> None:
    """
    Update MF table's asset_class/asset_sub_class from mapping on raw_entity_name,
    then insert unmapped names into mapping with PENDING_AI.

    ack_ids limits both statements to those filings' MF rows (None = whole table). The chunk
    runner scopes each batch to its own filings and runs one whole-table pass per chunk
    (python -m src.mf_mapping_enrichment), so rows an earlier pass left unclassified are
    still picked up (2026-11-05).

    The two full-table COUNT queries this used to run (~90s each, every batch) are gone: the
    first only fed a log line, the second only skipped an INSERT that is a no-op when no
    name is missing (2026-11-05).
    """
    if ack_ids is not None and not ack_ids:
        return
    scope = _ack_filter(ack_ids)

    # 1) MERGE to copy classes into MF table
    # The mapping table can carry more than one row for the same fund (e.g.
    # case/whitespace variants of raw_entity_name that collapse to the same
    # normalized key). A MERGE whose USING side has duplicate keys errors
    # with MERGE_TARGET_ROW_MULTIPLE_MATCHES, so pick a single row per
    # normalized key here, preferring an already-classified row over a
    # PENDING_AI placeholder.
    dedup_source = f"""
        SELECT k, asset_class, asset_sub_class, sec_name, sec_src, sec_ticker
        FROM (
          SELECT
            lower(trim(raw_entity_name)) AS k,
            asset_class,
            asset_sub_class,
            max(nullif(trim(canonical_fund_name), '')) OVER (PARTITION BY lower(trim(raw_entity_name))) AS sec_name,
            max(canonical_name_source) OVER (PARTITION BY lower(trim(raw_entity_name))) AS sec_src,
            max(canonical_ticker) OVER (PARTITION BY lower(trim(raw_entity_name))) AS sec_ticker,
            row_number() OVER (
              PARTITION BY lower(trim(raw_entity_name))
              ORDER BY
                CASE WHEN asset_class <> 'PENDING_AI' THEN 0 ELSE 1 END,
                asset_class,
                asset_sub_class
            ) AS rn
          FROM {mapping_db}.{mapping_table}
        )
        WHERE rn = 1
    """
    if overwrite_existing:
        merge_sql = f"""
        MERGE INTO {mf_db}.{mf_table} AS m
        USING ({dedup_source}) f
        ON lower(trim(m.raw_entity_name)) = f.k
        WHEN MATCHED AND TRUE{scope} THEN UPDATE SET
          asset_class = f.asset_class,
          asset_sub_class = f.asset_sub_class,
          {DISPLAY_SET}
        """
    else:
        missing = "(coalesce(m.asset_class, '') = '' OR coalesce(m.asset_sub_class, '') = '')"
        merge_sql = f"""
        MERGE INTO {mf_db}.{mf_table} AS m
        USING ({dedup_source}) f
        ON lower(trim(m.raw_entity_name)) = f.k
        WHEN MATCHED AND (
          {missing} OR {DISPLAY_DIFFERS}
        ){scope} THEN UPDATE SET
          asset_class = CASE WHEN {missing} THEN f.asset_class ELSE m.asset_class END,
          asset_sub_class = CASE WHEN {missing} THEN f.asset_sub_class ELSE m.asset_sub_class END,
          {DISPLAY_SET}
        """
    _run_athena(merge_sql, mf_db, workgroup, s3_staging)

    # 1b) (2026-12-29) display name per (filed name, issuer) - the same pair the fee / performance rows match on.
    # A name held through different issuers shows each issuer's own matched fund ("500 Index Fund": Fidelity vs
    # Vanguard); a pair the matcher could not match shows the filed name. Pairs not in the table keep step 1's result.
    _run_athena(pair_merge_sql(mf_db, mf_table, mapping_db, scope), mf_db, workgroup, s3_staging)

    # 2) Insert unmapped names into mapping with PENDING_AI
    insert_sql = f"""
    INSERT INTO {mapping_db}.{mapping_table} (raw_entity_name, asset_class, asset_sub_class)
    SELECT DISTINCT m.raw_entity_name, 'PENDING_AI', 'PENDING_AI'
    FROM {mf_db}.{mf_table} m
    LEFT JOIN {mapping_db}.{mapping_table} f
      ON lower(trim(m.raw_entity_name)) = lower(trim(f.raw_entity_name))
    WHERE f.raw_entity_name IS NULL
      AND m.raw_entity_name IS NOT NULL
      AND trim(m.raw_entity_name) <> ''{scope}
    """
    _run_athena(insert_sql, mf_db, workgroup, s3_staging)

    # 3) Names with no mapping row yet show the filed name (2026-12-29)
    fill_sql = f"""
    UPDATE {mf_db}.{mf_table}
    SET display_fund_name = trim(raw_entity_name), name_source = 'filed'
    WHERE display_fund_name IS NULL AND raw_entity_name IS NOT NULL{_ack_filter(ack_ids, alias=None)}
    """
    _run_athena(fill_sql, mf_db, workgroup, s3_staging)


def main():
    """Whole-table pass (the chunk runner's per-chunk catch-up; see enrich_mf_classes)."""
    import os
    from dotenv import load_dotenv
    load_dotenv()
    mf_db = os.getenv("VALIDATED_GLUE_DB", "default")
    enrich_mf_classes(
        mf_db=mf_db,
        mf_table=os.getenv("VALIDATED_TABLE", "plan_mf_history_v3"),
        mapping_db=os.getenv("FUND_MAPPING_GLUE_DB", mf_db),
        mapping_table=os.getenv("FUND_MAPPING_TABLE", "fund_intelligence_mapping_mf"),
        workgroup=os.getenv("ATHENA_WORKGROUP", "primary"),
        s3_staging=os.getenv("ATHENA_STAGING_S3", ""),
        overwrite_existing=os.getenv("ENRICH_MF_OVERWRITE", "0") == "1",
    )
    print("[MF ENRICH] whole-table pass done", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
