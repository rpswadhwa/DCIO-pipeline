-- (2026-12-02) Review list: filings whose alternatives rows add up to more than their own Schedule H
-- can hold. cap = every certified line an alternative can sit on: partnership/JV, real estate,
-- 103-12, other investments, pooled separate accounts, master trust (plan_asset_allocation).
-- Flagged when alt > 110% of cap by more than $10M, or the filing has no certified row.
-- Causes seen in the 2026-12-02 audit: pooled schedule copied onto member filings (now scaled by
-- src/alt_shared_schedule.py), non-holding lines (now blocked by ALT_NON_HOLDING_REGEX), CIT/MF
-- funds typed as alternatives, amounts read at the wrong scale. Review only: nothing is changed.
CREATE OR REPLACE VIEW default.v_alt_over_certified_review AS
WITH alt AS (
  SELECT ack_id,
         count(*) AS alt_rows,
         sum(CAST(plan_investment_amt AS double)) AS alt_amt,
         max_by(raw_entity_name, CAST(plan_investment_amt AS double)) AS top_line,
         max(CAST(plan_investment_amt AS double)) AS top_line_amt
  FROM default.plan_alternatives_history
  GROUP BY 1
),
cert AS (
  SELECT ack_id,
         coalesce(max(TRY_CAST(nullif(trim(amt_joint_venture), '') AS double)), 0) AS c_jv,
         coalesce(max(TRY_CAST(nullif(trim(amt_real_estate), '') AS double)), 0) AS c_re,
         coalesce(max(TRY_CAST(nullif(trim(amt_103_12), '') AS double)), 0) AS c_103_12,
         coalesce(max(TRY_CAST(nullif(trim(amt_other_invest), '') AS double)), 0) AS c_other,
         coalesce(max(TRY_CAST(nullif(trim(amt_pooled_sep_acct), '') AS double)), 0) AS c_psa,
         coalesce(max(TRY_CAST(nullif(trim(amt_master_trust), '') AS double)), 0) AS c_mt
  FROM default.plan_asset_allocation
  GROUP BY 1
)
SELECT a.ack_id, p.plan_id, p.plan_name_clean AS plan_name, p.ein,
       a.alt_rows, a.alt_amt,
       c.c_jv + c.c_re + c.c_103_12 + c.c_other + c.c_psa + c.c_mt AS cert_cap,
       a.alt_amt - 1.1 * (c.c_jv + c.c_re + c.c_103_12 + c.c_other + c.c_psa + c.c_mt) AS excess_over_110pct,
       c.c_jv, c.c_re, c.c_103_12, c.c_other, c.c_psa, c.c_mt,
       a.top_line, a.top_line_amt,
       CASE WHEN c.ack_id IS NULL THEN 'no certified row' ELSE 'over certified' END AS reason
FROM alt a
LEFT JOIN cert c ON c.ack_id = a.ack_id
LEFT JOIN default.plan_master p ON p.ack_id = a.ack_id
WHERE c.ack_id IS NULL
   OR a.alt_amt - 1.1 * (c.c_jv + c.c_re + c.c_103_12 + c.c_other + c.c_psa + c.c_mt) > 10000000
