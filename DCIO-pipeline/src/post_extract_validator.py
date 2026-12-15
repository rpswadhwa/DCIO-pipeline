"""
post_extract_validator.py
~~~~~~~~~~~~~~~~~~~~~~~~~
Post-extraction validation gate for the DCIO Form 5500 pipeline.

Compares per-PDF mutual fund totals against reference totals in the Glue
table `plan_master_index_universe`.  PDFs within the tolerance threshold
have their MF rows written to `plan_mf_history_v3` with the columns:
  ack_id              — pdf_stem (filename without .pdf)
  raw_entity_name     — issuer_name
  plan_investment_amt — current_value (float)

Failures are written to a separate error table.

Required env vars:
    ATHENA_STAGING_S3   — S3 path for Athena query result staging
    VALIDATED_S3_PATH   — S3 path registered for plan_mf_history_v3
"""

import logging
import os
import sqlite3
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

import pandas as pd

import re as _re

_SHARES_OF_PREFIX_RE = _re.compile(
    r"^[\d,]+(?:\.\d+)?\s+shares?\s+of\s+", _re.IGNORECASE
)

_FUND_KEYWORDS = frozenset({
    "fund", "etf", "trust", "portfolio", "index", "series",
    "blend", "growth", "income", "balanced", "bond", "equity",
    "market", "international", "global", "allocation", "target",
    "stable", "value", "core", "select", "total", "money",
    "retirement", "horizon", "lifecycle", "moderate", "aggressive",
    "conservative", "dividend", "appreciation", "opportunity",
})

_MANAGER_KEYWORDS = frozenset({
    "management", "company", "advisors", "adviser", "partners",
    "associates", "group", "llc", "inc", "corp", "corporation",
    "capital", "investments", "asset", "financial", "securities",
    "services", "solutions", "holdings",
})

_KNOWN_MANAGERS = frozenset({
    "vanguard", "fidelity", "blackrock", "pimco",
    "t rowe price", "t. rowe price", "jpmorgan", "jp morgan",
    "goldman sachs", "state street", "ssga", "charles schwab",
    "schwab", "american funds", "dimensional", "dfa",
    "northern trust", "metlife", "prudential", "principal",
    "empower", "transamerica", "lincoln", "john hancock", "mfs",
    "putnam", "invesco", "franklin templeton", "columbia",
    "american century", "nuveen", "tiaa", "cref", "calvert",
    "dodge and cox", "dodge & cox", "wellington", "parametric",
    "pacific investment management company", "ishares",
    "metropolitan west", "metwest", "neuberger berman", "baird",
    "william blair", "western asset", "loomis sayles",
    "vanguard group", "the vanguard group",
    "fidelity investments", "blackrock inc",
})

_SHARE_CLASS_RE = _re.compile(
    r"\b(class\s+[a-z]|institutional|investor|admiral|signal|"
    r"premium|select|premier|r[\s-]?\d+(?=\s|$)|i\s*shares?)\b",
    _re.IGNORECASE,
)

# (2026-11-24) Bullet / check-box glyphs: some PDFs print a symbol (in a font with no Unicode
# map) before fund names and in the table's tick-box columns, so pdfplumber reads
# "(cid:98) Vanguard Explorer Adm" or "FID 500 INDEX Mutual Fund (cid:98) (cid:98)" (the name
# cleaner later turns these into "cid98", sometimes glued on: "Mutual Fundcid98"). junk_detect
# deletes any name containing cidNN as an OCR glyph artifact, which wiped every holding in 15
# filings / $2.6B gap (retry2, e.g. ack 20261013131716NAL0003894433001). A marker that stands
# between words or at either end of one is removed; one INSIDE a word (a letter directly on both
# sides, "Va(cid:72)guard") means the word itself is garbled, so the row is left for the junk rule.
_GLYPH_MARKER_RE = _re.compile(r"\(\s*cid\s*:\s*\d+\s*\)|cid\d+", _re.IGNORECASE)
_GLYPH_INWORD_RE = _re.compile(r"(?<=[A-Za-z])(?:\(\s*cid\s*:\s*\d+\s*\)|cid\d+)(?=[A-Za-z])", _re.IGNORECASE)


def strip_glyph_markers(rows: List[Dict]) -> int:
    """Remove unmapped-glyph markers from issuer_name / investment_description, in place, unless
    a marker sits inside a word. Returns the number of rows changed."""
    changed = 0
    for row in rows:
        hit = False
        for field in ("issuer_name", "investment_description"):
            val = row.get(field)
            if not isinstance(val, str) or "cid" not in val.lower() or _GLYPH_INWORD_RE.search(val):
                continue
            new = " ".join(_GLYPH_MARKER_RE.sub(" ", val).split())
            if new != val.strip() and _re.search(r"[A-Za-z]{2}", new):
                row[field] = new
                hit = True
        changed += hit
    return changed


def _normalize_for_manager_check(text):
    """Strip common wrapper words before checking against known managers."""
    t = text.lower().strip()
    t = _re.sub(r"^the\s+", "", t)
    t = _re.sub(r"\s+(inc\.?|llc\.?|corp\.?|group|company|co\.?)$", "", t).strip()
    return t

_GENERIC_CATEGORIES = frozenset({
    "registered investment company", "pooled separate account",
    "insurance general account", "group annuity contract",
    "stable value fund", "self-directed accounts",
    "self-directed brokerage account", "participant loan fund",
    "common collective trust", "collective investment trust",
    "separate account", "general account", "annuity contract",
    "variable annuity", "fixed annuity", "bank collective fund",
    "guaranteed investment contract", "gic", "brokerage account",
    "mutual fund", "money market", "common stock", "reit",
    "foreign currency", "employer securities",
})

_SHARE_CLASS_STRONG_RE = _re.compile(
    r"\b(r[\s-]?[1-6](?=\s|$)|institutional(?:\s+(?:plus|shares?))?|investor\s+shares?|"
    r"admiral\s+shares?|signal\s+shares?|class\s+[a-z]|i\s*shares?|etf)\b",
    _re.IGNORECASE,
)

# Some Schedule H, 4i tables put the asset-type category (not the fund name) in the
# "Description of Investment" column, followed only by a share/unit count bled in from
# an adjacent column, e.g. "Mutual Fund - 738 Shares" or "Pooled Separate Account - 783".
# That is a near-zero-information placeholder, not a name -- strip the trailing count so
# it can be checked against _GENERIC_CATEGORIES like any other bare category label.
_TRAILING_COUNT_RE = _re.compile(
    r"[-–]\s*[\d,]+(?:\.\d+)?\s*(?:shares?|units?)?\s*$", _re.IGNORECASE,
)

def _score_as_fund_name(text):
    if not text or not text.strip():
        return -999
    t = text.strip().lower()
    # Collapse internal spaces (PDF extraction can add spaces mid-word)
    t_collapsed = _re.sub(r"\s+", " ", t)
    t_nospace = t_collapsed.replace(" ", "")
    # Generic investment category label — strongly penalise
    if t_collapsed in _GENERIC_CATEGORIES:
        return -50
    for cat in _GENERIC_CATEGORIES:
        if cat.replace(" ", "") == t_nospace:
            return -50
    # Same penalty when the category label has a share/unit count tacked on
    # ("mutual fund - 738 shares" -> "mutual fund").
    _decounted = _TRAILING_COUNT_RE.sub("", t_collapsed).strip()
    if _decounted and _decounted != t_collapsed and _decounted in _GENERIC_CATEGORIES:
        return -50
    words = set(_re.findall(r"\w+", t))
    score = 0
    score += len(words & _FUND_KEYWORDS) * 3
    score -= len(words & _MANAGER_KEYWORDS) * 4
    if t in _KNOWN_MANAGERS or _normalize_for_manager_check(t) in _KNOWN_MANAGERS:
        score -= 20
    if _SHARE_CLASS_STRONG_RE.search(text):
        score += 15
    elif _SHARE_CLASS_RE.search(text):
        score += 10
    if _re.search(r"\b20[2-9]\d\b", text):
        score += 20
    word_count = len(text.split())
    if 3 <= word_count <= 12:
        score += 2
    return score

def _clean_description(desc):
    """Strip leading share-count prefix from description."""
    return _SHARES_OF_PREFIX_RE.sub("", desc).strip()

def pick_fund_name(issuer_name, investment_description):
    """Return whichever of issuer_name / investment_description looks more like a fund name.
    Strips share-count prefix (e.g. '3,478,894.31 shares of ') from description first.
    """
    issuer = str(issuer_name or "").strip()
    desc = _clean_description(str(investment_description or "").strip())
    from .ditto_fix import is_junk_name
    if is_junk_name(desc):
        desc = ""
    if not issuer and not desc:
        return ""
    if not issuer:
        return desc
    if not desc:
        return issuer
    return desc if _score_as_fund_name(desc) > _score_as_fund_name(issuer) else issuer





logger = logging.getLogger(__name__)

MF_ASSET_TYPES = frozenset({"mutual fund", "index fund", "etf", "target date fund"})
# Rollup/placeholder line items that are sometimes mistagged with an MF asset_type but are
# NOT a real holding -- summing them double-counts money already captured by the plan's real
# itemized fund rows (e.g. Loyola University Chicago, 2026-09-20: a single "See Attached" row
# equal to the plan's entire certified mutual-fund total, sitting alongside the real per-fund
# breakdown). "see attached" already exists in junk_detect.py's V3_WRONGTYPE_EXACT denylist,
# but _route_mf_from_staging is a raw-SQL router that never calls junk_detect -- this filters
# the same known-junk names directly in the routing query so they can't be reintroduced here.
MF_ROUTING_EXCLUDE_NAMES = frozenset({"see attached"})
# Money market funds never go to plan_mf_history_v3 (policy since 54adb98a), but that rule keys
# on asset_type "money market fund". These plans print an MMF that staging types "mutual fund";
# the MF router skips rows whose lowercased name matches. Add a plan only after checking its PDF.
# (2026-12-11) Washington University Retirement Savings Plan: "Vanguard Treasury MoneyMkt Inv"
# ($104,251,217); the plan's fair-value note counts it under "Money Market Funds". User: remove it.
MF_MMF_NAME_PLANS: Dict[str, str] = {
    "430653611-001": r"^vanguard treasury moneymkt inv( |$)",
}
# Rows the alt router must never route for a plan (keyword/brand/sponsor passes; the override
# pass is untouched). Lowercased-name regex per plan_id; add a plan only after checking its PDF.
# (2026-12-11) IBM 401(k) Plan: two State Street index separate accounts of listed REITs --
# "Real Estate Investment Trust (refer to Exhibit F)" $911.6M and "International Real Estate
# Index (refer to Exhibit K)" $274.7M. Exhibits F/K list public REIT shares; certified JV = $0.
ALT_SKIP_NAME_PLANS: Dict[str, str] = {
    "130871985-005": r"(real estate investment trust|international real estate index).*exhibit [fk]\b",
    # (2026-12-14) RTX Savings Plans Master Trust (4i pp.1-10) and John Hancock Pension Plan
    # (pp.29-30, 127-128): "REAL ESTATE INV TRST" is the printed security-type column of listed
    # REIT shares (American Tower, AvalonBay, Kilroy, CareTrust ...); the issuer sits in
    # raw_sponsor_name. RTX 112 rows / $462.3M, John Hancock 7 rows / $2.2M left the alt table.
    "132950148-001": r"^real estate inv trst$",
    "383261832-003": r"^real estate inv trst$",
    # (2026-12-15) Cigna Pension Plan 2025 (cusip_type_blocks): notes printed in the
    # corporate-debt blocks (BDC notes, PRISA LHC senior notes, infrastructure bonds),
    # staged as bond, that the keyword/brand passes pulled into alt: 9 rows / $69.3M.
    # User: fix for Cigna only.
    "061059331-006": r"^(blackrock private credit fund|fidelity private credit fund s|"
                     r"blackstone private credit fund|prisa lhc llc series [abj] senior|"
                     r"apa infrastructure ltd series|arc infrastructure wa pty ltd|"
                     r"newcastle coal infra\. grp\. ltd)$",
}
BAD_REFERENCE_COMPARISON_OVERRIDES = frozenset({
    ("20251010135251NAL0018754754001", "202777218-002"),
})


# ---------------------------------------------------------------------------
# Numeric helpers
# ---------------------------------------------------------------------------

def parse_currency_value(raw: Optional[str]) -> Optional[float]:
    """Parse a currency string to float, returning None on failure."""
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    cleaned = text.replace(",", "").replace("$", "").replace("(", "-").replace(")", "").strip()
    try:
        return float(cleaned)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Reference data loader
# ---------------------------------------------------------------------------

def load_reference(glue_db: str, table: str, workgroup: str,
                   s3_staging: str, ack_ids: Optional[List[str]] = None) -> Dict[str, Dict[str, object]]:
    """Query Athena for ack_id -> reference metadata.

    Returns only rows where amt_mutual_funds is a positive number.
    Rows with null or zero values are excluded (treated as SKIP at call time).
    ack_ids limits the read to those filings (None = whole table); a batch only ever looks up
    its own filings, and the unfiltered read cost ~90s per batch (2026-11-05).
    """
    import awswrangler as wr

    if ack_ids is not None:
        ack_ids = sorted({str(a).strip() for a in ack_ids if str(a).strip()})
        if not ack_ids:
            return {}
        where = " WHERE ack_id IN (" + ", ".join("'" + a.replace("'", "''") + "'" for a in ack_ids) + ")"
    else:
        where = ""

    # amt_cit is used by the MF reconciliation (stage 4); tolerate tables that lack it.
    try:
        sql = f"SELECT ack_id, plan_id, amt_mutual_funds, amt_cit FROM {glue_db}.{table}{where}"
        df = wr.athena.read_sql_query(sql=sql, database=glue_db, workgroup=workgroup, s3_output=s3_staging)
        _has_cit = True
    except Exception:
        sql = f"SELECT ack_id, plan_id, amt_mutual_funds FROM {glue_db}.{table}{where}"
        df = wr.athena.read_sql_query(sql=sql, database=glue_db, workgroup=workgroup, s3_output=s3_staging)
        _has_cit = False

    reference: Dict[str, Dict[str, object]] = {}
    for _, row in df.iterrows():
        ack_id = str(row["ack_id"]).strip() if row["ack_id"] is not None else ""
        if not ack_id:
            continue
        val = parse_currency_value(str(row["amt_mutual_funds"]))
        if val and val > 0:
            reference[ack_id] = {
                "plan_id": str(row.get("plan_id", "") or "").strip(),
                "amt_mutual_funds": val,
                "amt_cit": (parse_currency_value(str(row.get("amt_cit"))) or 0.0) if _has_cit else 0.0,
            }
        else:
            logger.debug("Skipping reference row ack_id=%s: amt_mutual_funds=%s", ack_id, row["amt_mutual_funds"])

    logger.info("Loaded %d reference entries from %s.%s", len(reference), glue_db, table)
    return reference


# ---------------------------------------------------------------------------
# MF total aggregator
# ---------------------------------------------------------------------------

def compute_extracted_mf_totals(rows: List[Dict],
                                 mf_types: frozenset = MF_ASSET_TYPES) -> Dict[str, float]:
    """Sum current_value for MF asset types, grouped by pdf_stem.

    Rows with unparseable current_value are skipped.  Missing pdf_stem
    values are skipped with a warning.
    """
    totals: Dict[str, float] = defaultdict(float)
    for row in rows:
        pdf_stem = str(row.get("pdf_stem", "") or "").strip()
        if not pdf_stem:
            logger.warning("Row missing pdf_stem, skipping: issuer=%s", row.get("issuer_name"))
            continue
        asset_type = str(row.get("asset_type", "") or "").strip().lower()
        if asset_type not in mf_types:
            continue
        val = parse_currency_value(row.get("current_value"))
        if val is None:
            logger.debug("Unparseable current_value for pdf_stem=%s: %s", pdf_stem, row.get("current_value"))
            continue
        totals[pdf_stem] += val
    return dict(totals)


def compute_extracted_all_types_totals(rows: List[Dict]) -> Dict[str, float]:
    """Sum extracted value per pdf_stem across ALL asset types, not just MF types.

    Mirrors build_mf_rows_df(rows, mf_only=False)'s population -- i.e. every row
    that would land in plan_holdings_staging, regardless of asset_type (junk /
    unparseable-value / no-name rows are still dropped by that same function).

    This is the correct "extracted" side for the OCR-fallback under-capture
    check: it must be compared against the certified amt_mutual_funds directly,
    NOT against plan_mf_history_v3 (which is already asset_type-filtered).
    Comparing against v3 would conflate a genuine extraction failure (OCR can
    fix this) with a plan that extracted fine but has rows sitting in staging
    with a blank/non-MF asset_type blocking promotion (a separate, deferred
    problem that OCR cannot fix).
    """
    staging_df = build_mf_rows_df(rows, mf_only=False)
    if staging_df.empty:
        return {}
    totals = staging_df.groupby("ack_id")["plan_investment_amt"].sum(min_count=1)
    return {str(k): float(v) for k, v in totals.dropna().items()}


# ---------------------------------------------------------------------------
# Duplicate detection helpers (used by dedup_plan_rows)
# ---------------------------------------------------------------------------
import difflib as _difflib

_DEDUP_VAL_TOL = 3.0        # a duplicate page can re-parse the same value +/- a dollar or two
# filler / share-class tokens that don't distinguish two funds
_DEDUP_STOP = {
    'fund', 'funds', 'fd', 'the', 'of', 'shares', 'share', 'cl', 'class', 'premier', 'inst',
    'institutional', 'adm', 'admiral', 'inv', 'investor', 'r', 'r6', 'r5', 'r4', 'r3', 'r2', 'r1',
    'a', 'b', 'c', 'k', 'i', 'ii', 'iii', 'n', 'y', 'z', 'trust', 'trusts', 'portfolio', 'port',
    'plus', 'pl', 'svc', 'service', 'retirement',
}


def _dd_clean(s):
    s = str(s or '').lower()
    # Fuse a stray punctuation/encoding-glitch char sitting BETWEEN two letters/digits
    # (a hyphenated compound like "Mid-Cap", a garbled apostrophe) instead of letting it
    # split one word into two tokens -- otherwise "Mid-Cap" (-> mid, cap) and "MidCap"
    # (-> midcap) fail to token-match even though they're the same fund name.
    s = _re.sub(r'(?<=[a-z0-9])[^a-z0-9\s](?=[a-z0-9])', '', s)
    return _re.sub(r'\s+', ' ', _re.sub(r'[^a-z0-9 ]', ' ', s)).strip()


def _dd_norm(s):
    """De-doubling normalize: collapse a repeated word run or a whole-phrase repeat.
    'Vanguard Vanguard Institutional Index' and 'X X' (phrase repeated) -> the single form."""
    toks = _dd_clean(s).split()
    out = []
    for t in toks:
        if not out or out[-1] != t:
            out.append(t)
    toks = out
    n = len(toks)
    for size in range(1, n // 2 + 1):
        if n % size == 0 and all(toks[i] == toks[i % size] for i in range(n)):
            toks = toks[:size]
            break
    return ' '.join(toks)


def _dd_sigtoks(s):
    return [t for t in _dd_clean(s).split() if t and t not in _DEDUP_STOP]


def _dd_tokmatch(a, b):
    if a == b:
        return True
    if len(a) >= 3 and len(b) >= 3 and (a.startswith(b) or b.startswith(a)):
        return True   # abbreviation: FID->FIDELITY, INC->INCOME
    return len(a) >= 4 and len(b) >= 4 and _difflib.SequenceMatcher(None, a, b).ratio() >= 0.82


def _dd_years(ts):
    return set(t for t in ts if _re.fullmatch(r'(19|20)\d\d', t))


def _dd_samefund(n1, n2):
    ta, tb = _dd_sigtoks(n1), _dd_sigtoks(n2)
    if not ta or not tb:
        return False
    ya, yb = _dd_years(ta), _dd_years(tb)
    if ya and yb and ya != yb:
        return False   # GUARD: different target-date years are different funds
    m = sum(1 for x in ta if any(_dd_tokmatch(x, y) for y in tb))
    return m / min(len(ta), len(tb)) >= 0.7


_DD_GENERIC_RE = _re.compile(
    r'(?i)^(college retirement equities fund|investments? at fair value|value of interest in|'
    r'dividends?\s*/?\s*interest|interest[- ]bearing cash|cash equivalents?|other assets)')
_DD_MANAGERS = {
    'fidelity', 'vanguard', 'american funds', 'pimco', 'blackrock', 'jp morgan', 'jpmorgan',
    'columbia', 'nuveen', 'putnam', 'mfs', 'dfa', 'pgim', 'charles schwab', 'schwab', 'bny mellon',
    'empower', 'principal', 'fidelity investments', 'fidelity management trust co',
    'fidelity management trust company', 'the vanguard group inc', 'great gray trust company',
    'sei trust company', 'baird asset management',
}


def _dd_is_generic(name):
    nd = _dd_norm(name)
    return bool(_DD_GENERIC_RE.match(str(name or '').strip())) or nd in _DD_MANAGERS or not _dd_sigtoks(name)


def _dd_is_dupe(v1, n1, v2, n2):
    """Return a rule name if the two (value, name) rows are the same holding, else False."""
    d = abs(v1 - v2)
    if d > _DEDUP_VAL_TOL:
        return False
    if _dd_norm(n1) == _dd_norm(n2):
        return 'norm_equal'                 # de-doubling / case / punctuation
    if _dd_samefund(n1, n2):
        return 'token_fuzzy'                # abbreviations, with year guard
    if d <= 0.5 and (_dd_is_generic(n1) != _dd_is_generic(n2)):
        return 'generic'                    # a generic/wrapper label == a specific holding (exact value)
    return False


def dedup_plan_rows(rows: List[Dict]):
    """Drop scrape-duplicates WITHIN each plan before validation and load.

    Two rows in the same plan (pdf_stem) with values within +/-$3 are the same holding when
    their names match under any of: de-doubling-normalized equality ('Vanguard Vanguard X' ==
    'Vanguard X'); token-fuzzy same-fund (abbreviations like FID->Fidelity, guarded so adjacent
    target-date years never merge); or a generic/wrapper label ('College Retirement Equities
    Fund variable annuities', a bare manager name) sitting at the SAME value as a specific
    holding (an extraction-created phantom copy). Duplicates never a second real position, so
    dropping the extra copies is safe; keeps the most specific/complete name. Returns
    (deduped_rows, n_removed). Rows with no/zero value are never deduped.

    Must run up front -- BEFORE compute_extracted_mf_totals -- so both the pass/fail total and
    the loaded rows exclude duplicates; otherwise dupes inflate a plan's MF total -> false OVER.
    """
    n = len(rows)
    vals = [None] * n
    names = [''] * n
    by_stem = defaultdict(list)
    for i, row in enumerate(rows):
        v = parse_currency_value(row.get("current_value"))
        if v is not None and v > 0:
            vals[i] = v
            names[i] = pick_fund_name(row.get("issuer_name"), row.get("investment_description")) or ""
            by_stem[str(row.get("pdf_stem", "") or "").strip()].append(i)

    removed_idx = set()
    for stem, idxs in by_stem.items():
        m = len(idxs)
        if m < 2:
            continue
        parent = list(range(m))

        def find(x):
            while parent[x] != x:
                parent[x] = parent[parent[x]]
                x = parent[x]
            return x

        for a in range(m):
            for b in range(a + 1, m):
                ia, ib = idxs[a], idxs[b]
                if _dd_is_dupe(vals[ia], names[ia], vals[ib], names[ib]):
                    ra, rb = find(a), find(b)
                    if ra != rb:
                        parent[ra] = rb
        comp = defaultdict(list)
        for a in range(m):
            comp[find(a)].append(a)
        for members in comp.values():
            if len(members) < 2:
                continue
            # keep the most informative: specific (non-generic), then longest name, then earliest
            best = min(members, key=lambda a: (_dd_is_generic(names[idxs[a]]), -len(names[idxs[a]]), idxs[a]))
            for a in members:
                if a != best:
                    removed_idx.add(idxs[a])

    if not removed_idx:
        return rows, 0
    out = [row for i, row in enumerate(rows) if i not in removed_idx]
    return out, len(removed_idx)


# File-derived vehicle types that are explicitly NOT mutual funds (mirrors build_mf_rows_df's
# _non_mf). Rows carrying one of these are real holdings even when an MF-oriented junk rule
# fires on their name.
_FILE_TYPED_NON_MF = frozenset({
    "common stock", "preferred stock", "employer stock", "common/collective trust fund",
    "commingled fund", "separately managed account", "self-directed brokerage account",
    "guaranteed insurance contract", "guaranteed investment contract", "stable value fund",
    "insurance general account", "group annuity contract", "partnership interest", "currency",
    "joint venture", "real estate", "hedge fund", "bond", "derivative",
    "103-12 investment entity", "short-term investment fund",
})
# junk_detect reasons that only say "wrong asset type for the MF table".
_MF_ONLY_JUNK_REASONS = (
    "v3 cleanup: non-MF vehicle",
    "v3 cleanup: confirmed individual stock",
    "v3 cleanup: bare foreign-currency",
    # A coupon%+maturity name is a real bond, junk only for the MF table. RTX (2026-10-14)
    # lost 2,727 file-typed bonds / $13.1B from staging to this rule.
    "individual bond (coupon% + maturity date",
)


def _is_file_typed_non_mf(row) -> bool:
    return str(row.get("asset_type", "") or "").strip().lower() in _FILE_TYPED_NON_MF


# An untyped row whose NAME is a security (coupon%+maturity bond, 144A / US Treasury issue,
# a confirmed individual-stock name) is a real holding too: it belongs in staging like its
# file-typed neighbours. Merck (2026-10-20) lost 107 untyped Treasury strips / muni /
# sovereign bonds, $351.8M; CA Ironworkers $4.7M, Central PA Teamsters $1.1M. The other
# "non-MF vehicle" names (master-trust interest, financial-statement narrative) stay dropped.
_UNTYPED_SECURITY_RE = _re.compile(r"144a|^u\.?\s?s\.? treasury", _re.IGNORECASE)
# Boilerplate entries that are only a Treasury issuer label ("US TREASURY N/B"); kept when
# the file typed the row (Central PA Teamsters 2026-10-20: 4 bonds, $8.2M).
_TYPED_TREASURY_RE = _re.compile(r"^\s*u\.?\s?s\.? treasury\b", _re.IGNORECASE)


def _junk_restorable(row, reason: str) -> bool:
    """True if a junk_detect drop only means "not a mutual fund" for this row."""
    if _is_file_typed_non_mf(row):
        if reason.startswith(_MF_ONLY_JUNK_REASONS):
            return True
        return reason.startswith("v3 cleanup: boilerplate") and bool(
            _TYPED_TREASURY_RE.search(str(row.get("fund_name", "") or "")))
    if str(row.get("asset_type", "") or "").strip():
        return False
    if reason.startswith(("individual bond (coupon% + maturity date", "v3 cleanup: confirmed individual stock")):
        return True
    return reason.startswith("v3 cleanup: non-MF vehicle") and bool(
        _UNTYPED_SECURITY_RE.search(" ".join(str(row.get("fund_name", "") or "").split())))


def _write_junk_drop_log(drop_log):
    """Write rows removed by the JUNK_FILTER stage to a CSV for audit/visibility.
    drop_log: list of (ack_id, name, value, reason). Best-effort; never fatal."""
    import csv as _csv
    import os as _os
    from datetime import datetime as _dt
    out_dir = _os.getenv("OUTPUT_DIR", "data/outputs")
    try:
        _os.makedirs(out_dir, exist_ok=True)
        path = _os.path.join(out_dir, "junk_dropped_%s.csv" % _dt.now().strftime("%Y%m%d_%H%M%S"))
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = _csv.writer(f)
            w.writerow(["ack_id", "name", "value", "reason"])
            w.writerows(drop_log)
        logger.info("JUNK_FILTER drop log -> %s (%d rows)", path, len(drop_log))
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not write junk drop log: %s", exc)


_SUBTOTAL_PREFIX_RE = _re.compile(r'(?i)^\s*(?:sub)?total\b')


def _trailing_subtotal_type(name: str) -> str:
    """If `name` is a TRAILING type-subtotal line -- either "Total ... <type>" or a bare
    type-label line ("Common/Collective Trusts", "Registered Investment Companies") -- return
    its canonical asset type, else ''. A plain fund name never qualifies: it must start with
    Total/Subtotal, or be exactly a type label (fullmatch)."""
    from .asset_type_patterns import detect_asset_type, detect_asset_type_strict
    n = (name or "").strip().rstrip(':')
    if not n:
        return ''
    t = detect_asset_type(n)
    if not t:
        return ''
    if _SUBTOTAL_PREFIX_RE.match(n):          # "Total investments in mutual funds"
        return t
    if detect_asset_type_strict(n):           # bare type-label line "Common/Collective Trusts"
        return t
    return ''


def apply_trailing_subtotal_types(rows: List[Dict]) -> int:
    """Reverse-propagate asset type from a TRAILING subtotal line to the still-untyped rows
    above it (the block it summarizes). FALLBACK ONLY: fills a row's asset_type only when it
    is still BLANK after section-heading + per-row-type detection. Rows are processed in
    reading order (page, row_id); a type-subtotal -- or an already-typed row -- ends the
    block. Runs BEFORE junk removal, while the subtotal lines are still present. Mutates rows
    in place; returns the number of rows back-filled."""
    def _key(r):
        try:
            return (int(r.get("page_number", 0) or 0), int(r.get("row_id", 0) or 0))
        except (TypeError, ValueError):
            return (0, 0)
    def _name(r):
        return (str(r.get("issuer_name", "") or "") + " " +
                str(r.get("investment_description", "") or "")).strip()
    buffer: List[Dict] = []
    filled = 0
    for r in sorted(rows, key=_key):
        sub_type = _trailing_subtotal_type(_name(r))
        if sub_type:
            for b in buffer:
                if not str(b.get("asset_type", "") or "").strip():
                    b["asset_type"] = sub_type
                    filled += 1
            buffer = []
        elif str(r.get("asset_type", "") or "").strip():
            buffer = []          # already typed by heading/per-row -> block boundary
        else:
            buffer.append(r)
    return filled


# ---------------------------------------------------------------------------
# Tolerance check
# ---------------------------------------------------------------------------

def validate_pdf(extracted: float, expected: float,
                 tolerance: float) -> Tuple[bool, float]:
    """Return (passes, pct_diff) for a single PDF.

    pct_diff = abs(extracted - expected) / expected
    """
    if expected <= 0:
        raise ValueError(f"expected must be > 0, got {expected}")
    pct_diff = abs(extracted - expected) / expected
    return pct_diff <= tolerance, pct_diff


# ---------------------------------------------------------------------------
# DataFrame builders
# ---------------------------------------------------------------------------

_MF_PREFIX_RE = _re.compile(r'^\s*mutual\s+funds?\s*[-,:]?\s*', _re.IGNORECASE)
_MF_NAME_FILLER_RE = _re.compile(
    r'(?i)\b(sub)?totals?\b|\bcontinued\b|\bshares\b|\bregistered\s+investment\s+compan\w*\b'
    r'|\binvestments?\b|\bn/?a\b|[^A-Za-z]')
# "Investments at fair value: <fund>" / "Investments, at net asset value" / etc. --
# a Schedule H column-(b) accounting label extraction boilerplate prepends to the
# fund name (also seen with "determined by quoted market prices" / "as quoted by
# the custodian" inserted before the colon). Ported from the 2026-09-11 v3-cleanup
# reconciliation (282 names / $1.39B contaminated this way in plan_mf_history_v3).
_FAIR_VALUE_PREFIX_RE = _re.compile(
    r'(?i)^investments?,?\s*at\s*(?:fair\s+value|net\s+asset\s+value)'
    r'(?:\s+determined\s+by\s+quoted\s+market\s+prices)?'
    r'(?:\s+as\s+quoted\s+by\s+the\s+custodian)?'
    r'\s*[:,\-]?\s*')
# "Value of Interest in Registered Investment Companies/Mutual Fund(s)/Master Trust(s):
# <fund>" (and the shorter "Interest in ..." variant without "Value of") -- a second
# Schedule H accounting-label boilerplate family, often followed by a region/ticker
# code fragment ("Global Region - USD MFO ...") or a "continued" page-break artifact
# before the real fund name. Ported from the 2026-09-11 v3-cleanup reconciliation
# (105 names / ~$1.85B contaminated this way in plan_mf_history_v3).
_VALUE_OF_INTEREST_PREFIX_RE = _re.compile(
    r'(?i)^(?:value\s+of\s+)?interest\s+in\s*'
    r'(?:registered\s+investment\s+companies|mutual\s+funds?|master\s+trusts?)?'
    r'\s*[:,\-]?\s*')
_VOI_REGION_CODE_RE1 = _re.compile(r'(?i)^[a-z ]*region\s*-\s*usd\s*(?:mfc|mfo)?\s*')
_VOI_REGION_CODE_RE2 = _re.compile(r'(?i)^[a-z ]*-\s*usd\s*(?:mfc|mfo)?\s*')
_VOI_CONTINUED_RE = _re.compile(r'(?i)^continued\s+')
_ANNUITY_VEHICLE_RE = _re.compile(
    r'(?i)(variable\s+annuit|annuity\s+(account|contract|compan|co\b)'
    r'|insurance\s+(and\s+)?annuity|traditional\s+annuity|\bCREF\b'
    r'|college\s+retirement\s+equities|teachers\s+insurance\s+and\s+annuity)')


_TRAILING_VALUE_RE = _re.compile(
    r'(?i)(\s+(\d{1,3}(,\d{3})+|\d{5,}|\d[\d,\.]*\s+(shares?|units?|shs)))+\s*$')


# Total-line / participant-loan-line detector (FIX 19, Mode 2 over-capture).
# Audited 4i schedules end with grand-total / plan-total lines that some layouts
# (e.g. Amazon 401k) capture as a "holding": e.g. the literal line
#   TOTAL INVESTMENTS (EXCLUDING PARTICIPANT LOANS) 34,167,624
# gets loaded as a fund named "EXCLUDING" / "TOTAL INVESTMENTS ..." worth $34.2B,
# swamping the real ~$2B mutual-fund sleeve. Participant-loan lines
# ("...10.5%, MATURING THROUGH 2050") also leak in as junk names ("105 MATURING THROUGH").
# Every total-label pattern is ANCHORED at start-of-name because genuine funds lead with a
# brand/manager token ("Vanguard Total Stock Market", "PIMCO Total Return") -- a total line
# leads with the label itself. "investments" is matched plural-only so singular fund names
# like "Total Investment Grade Credit" are never hit.
_TOTAL_LINE_RE = _re.compile(
    r'(?i)('
    r'excluding\s+participant\s+loans?'            # (EXCLUDING PARTICIPANT LOANS) -- any position
    r'|maturing\s+through'                          # participant-loan line fragment
    r'|^\s*excluding\b'                             # captured fragment 'EXCLUDING'
    r'|^\s*grand\s+total\b'
    r'|^\s*(sub[-\s]?)?total\s*$'                   # bare 'Total' / 'Subtotal' / 'Sub-total'
    r'|^\s*total\s+investments\b'                   # TOTAL INVESTMENTS (plural)
    r'|^\s*total\s+(net\s+)?assets?\b'              # TOTAL (NET) ASSETS
    r'|^\s*total\s+(mutual\s+funds?|common\s+stock|collective|holdings?|value)\b'
    r')')


# CUSIP/SEDOL-continuation-line artifact detector (FIX 20, Mode 1 over-capture).
# Northern-Trust-style master-trust schedules ("5500 Supplemental Schedules") render each
# holding as a TWO-line record: line 1 = "<security desc> <shares> <cost> <current value>",
# line 2 = "CUSIP: <9-char id>" (or, for non-US securities, "SEDOL: <7-char id>"). The extractor
# mis-reads the id-continuation line as its own holding -- name becomes "CUSIP"/"SEDOL" (or a
# wrapped fund-name tail like "INDEX FD ADMIRAL SHS CUSIP") and the id itself (e.g. 989207105)
# parses as a $989M "value". Schlumberger master trust alone produced ~896 such CUSIP rows
# summing to $352B of fake AUM; the single-token "SEDOL" case ($39.8B / 9,122 rows found in the
# 2026-10-01 staging review) is the identical artifact under the sibling identifier scheme --
# junk_detect.py's _MULTI_SEDOL_RE only catches two SEDOLs spliced together, not this bare form.
# Neither token ever appears in a genuine fund name, so matching either anywhere is zero-FP.
_CUSIP_ARTIFACT_RE = _re.compile(r'(?i)\b(CUSIP|SEDOL)\b')


def _strip_trailing_value_tokens(name: str) -> str:
    """Strip share-count / value tokens that bled onto the end of a fund name from
    adjacent columns (e.g. 'Vanguard Mid-Cap Index Admiral 2,437',
    'ISHARES CORE MSCI EAFE ETF 2127315', 'Fidelity Advisor Intl 15,751 shares 408,266').
    Only removes comma-grouped numbers, >=5-digit bare integers, and 'N shares/units'
    tokens -- so 4-digit target-date years (2050) and index numbers (500/2000) are kept.
    """
    if not name:
        return name
    cleaned = _TRAILING_VALUE_RE.sub('', name).strip()
    return cleaned or name


def _normalize_mf_name(name: str) -> str:
    """Strip a leading 'Mutual Fund(s)' type label from a candidate fund name and reject
    subtotal / type-only rows. Audited MF sub-schedules prepend the asset-type label to
    each fund ('Mutual Fund Fidelity 500 Index') and emit section subtotals
    ('Mutual Funds Total') / nameless placeholders ('Mutual Fund N/A'). Returns the cleaned
    name, or '' for subtotal/type-only rows (so the name-quality gate drops them).
    """
    n = (name or "").strip()
    if not n:
        return ""
    if n.lower().startswith("mutual fund"):
        stripped = _MF_PREFIX_RE.sub("", n).strip()
        residual = _MF_NAME_FILLER_RE.sub(" ", stripped)
        if not _re.search(r"[A-Za-z]", residual):
            return ""
        return stripped
    if _FAIR_VALUE_PREFIX_RE.match(n):
        stripped = _FAIR_VALUE_PREFIX_RE.sub("", n).strip()
        stripped = _re.sub(r"^[\-:,\s]+", "", stripped)
        # a bare "Mutual Fund" residual (e.g. "Investments at fair value: Mutual
        # Fund") names no specific fund either -- drop it like any other
        # subtotal/type-only row instead of writing the boilerplate itself.
        if stripped.strip().lower() in ("mutual fund", "mutual funds"):
            return ""
        residual = _MF_NAME_FILLER_RE.sub(" ", stripped)
        if not _re.search(r"[A-Za-z]", residual):
            return ""
        return stripped
    if _VALUE_OF_INTEREST_PREFIX_RE.match(n):
        stripped = _VALUE_OF_INTEREST_PREFIX_RE.sub("", n).strip()
        stripped = _re.sub(r"^[\-:,\s]+", "", stripped)
        stripped = _VOI_REGION_CODE_RE1.sub("", stripped)
        stripped = _VOI_REGION_CODE_RE2.sub("", stripped)
        stripped = _VOI_CONTINUED_RE.sub("", stripped).strip()
        # a bare "(Mutual Funds)" / "Registered Investment Companies" residual names
        # no specific fund -- drop it like any other subtotal/type-only row.
        if _re.match(
            r'(?i)^[\s\(\)]*(?:registered\s+investment\s+companies|mutual\s+funds?'
            r'|master\s+trusts?)?[\s\(\)]*$', stripped):
            return ""
        if not _re.search(r"[A-Za-z]", stripped):
            return ""
        return stripped
    return n


def build_mf_rows_df(rows: List[Dict],
                     mf_types: frozenset = MF_ASSET_TYPES,
                     validation_status: str = "UNVALIDATED",
                     mf_only: bool = True) -> pd.DataFrame:
    """Build the plan_mf_history_v3 DataFrame from MF rows for a passing PDF.

    Filters to MF asset types only and maps to the three target columns:
      ack_id              ← pdf_stem
      raw_entity_name     ← issuer_name
      plan_investment_amt ← current_value (parsed to float)

    Rows with unparseable current_value are included with NaN.
    """
    # Non-MF asset types that must NOT be loaded into the MF table even if unclassified elsewhere.
    _non_mf = {"common stock","preferred stock","employer stock","common/collective trust fund",
               "commingled fund","separately managed account","self-directed brokerage account",
               "participant loan","guaranteed insurance contract","guaranteed investment contract",
               "stable value fund","insurance general account","group annuity contract",
               "partnership interest","currency",
               "joint venture","real estate","hedge fund","bond","derivative",
               "103-12 investment entity"}
    records = []
    for row in rows:
        asset_type = str(row.get("asset_type", "") or "").strip().lower()
        _val = parse_currency_value(row.get("current_value"))
        # FIX 21 (garbage-value guard): no single mutual-fund holding in one plan is $20B+
        # (largest observed legit position ~$8.5B). A value at/above that is a parse error --
        # e.g. triple-rendered PDFs where every digit repeats 3x ("444000777777000222" ~ 4.4e17),
        # concatenated columns, or master-trust aggregate lines. Treat as no value so the row is
        # dropped (blank-type) / not counted, instead of inflating the plan's MF total.
        if _val is not None and _val >= 2e10:
            _val = None
        # Load MF-typed rows; also load blank/unknown-type rows that have a value
        # (the "no asset type" case -> classify in post-processing). Skip explicit non-MF.
        # mf_only=True (MF table): drop explicit non-MF vehicle types here.
        # mf_only=False (staging): KEEP all vehicle types (tagged with asset_type) so CITs/
        # stocks/bonds land in staging and can be routed to their own tables downstream.
        if mf_only and asset_type in _non_mf:
            continue
        if mf_only and asset_type and asset_type not in mf_types:
            continue
        if not asset_type and _val is None:     # blank type with no value = junk, drop in both
            continue
        # mf_only=True has no staging table downstream to hold a blank-type row for later
        # reclassification -- this branch is the row's only stop before plan_mf_history_v3.
        # Letting a blank-type-with-value row through here writes an unclassified name
        # (individual stocks, bonds, GIC/insurance contract text, "Interest in Master Trust"
        # boilerplate, etc.) straight into the MF-only table with no vetting at all -- the
        # root cause identified for the 2026-09-08 v3 contamination cleanup (2,403 names /
        # $6.41B). mf_only=False keeps these rows deliberately (staging IS the reclassification
        # holding area); mf_only=True must drop them instead.
        if mf_only and not asset_type:
            continue
        _name = _strip_trailing_value_tokens(_normalize_mf_name(pick_fund_name(row.get("issuer_name"), row.get("investment_description"))))
        # Name-quality gate: drop blank / numeric-only (bond rates, share counts, mis-mapped
        # columns) and "Mutual Fund(s) Total/Shares/N-A" subtotal/type-only rows
        # (_normalize_mf_name returns '' for those).
        if not _name or not _re.search(r"[A-Za-z]", _name):
            continue
        # Mode 2 over-capture: drop grand-total / plan-total lines and participant-loan
        # line fragments captured as a holding (e.g. Amazon's $34.2B "TOTAL INVESTMENTS
        # (EXCLUDING PARTICIPANT LOANS)" row). Anchored patterns keep real "Total Return"/
        # "Total Stock Market" funds (see _TOTAL_LINE_RE).
        if _TOTAL_LINE_RE.search(_name):
            continue
        # Mode 1 over-capture: drop CUSIP/SEDOL-continuation-line artifacts (name contains the
        # token "CUSIP" or "SEDOL"; the security id was mis-read as the value). See _CUSIP_ARTIFACT_RE.
        # Staging keeps a file-typed row: "Republic of philippines sedol 2mr8kd2", typed Bond with
        # its real value -- Teamsters Philadelphia lost 7 bonds / $1.6M (2026-10-20).
        if _CUSIP_ARTIFACT_RE.search(_name) and (mf_only or asset_type not in _FILE_TYPED_NON_MF):
            continue
        # Scope: annuity / insurance vehicles (CREF, TIAA Traditional, Voya/Empower
        # Retirement Insurance & Annuity, variable annuity accounts) are not mutual funds --
        # UNLESS the filing itself already tags/describes the row as a mutual fund (e.g. some
        # plans' Sch H tables list CREF accounts under a "Mutual fund" asset type/description;
        # certified totals for those filings include them, so excluding them undercaptures).
        _desc = str(row.get("investment_description", "") or "")
        _explicit_mf = asset_type == "mutual fund" or bool(_re.search(r"\bmutual\s+funds?\b", _desc, _re.IGNORECASE))
        if mf_only and not _explicit_mf and _ANNUITY_VEHICLE_RE.search(_name):
            continue
        records.append({
            "ack_id": str(row.get("pdf_stem", "") or "").strip(),
            "raw_entity_name": _name,
            "raw_sponsor_name": str(row.get("issuer_name", "") or "").strip(),
            "plan_investment_amt": _val,
            "asset_class": "PENDING_AI",
            "asset_sub_class": "PENDING_AI",
            "validation_status": validation_status,
            # Persist the deterministic, file-derived vehicle type so it is never lost.
            # Blank means "not identified from the file" (do NOT treat as mutual fund downstream).
            "asset_type": asset_type,
        })
    return pd.DataFrame(records, columns=[
        "ack_id",
        "raw_entity_name",
        "raw_sponsor_name",
        "plan_investment_amt",
        "asset_class",
        "asset_sub_class",
        "validation_status",
        "asset_type",
    ])




# ---------------------------------------------------------------------------
# Parquet writer (shared for both tables)
# ---------------------------------------------------------------------------

def write_parquet(df: pd.DataFrame, s3_path: str, glue_db: str,
                  table: str, partition_cols: Optional[List[str]],
                  mode: str = "append") -> None:
    """Write a DataFrame to S3 Parquet and register/update the Glue table."""
    import awswrangler as wr

    kwargs = dict(
        df=df,
        path=s3_path,
        dataset=True,
        mode=mode,
        compression="snappy",
        database=glue_db,
        table=table,
    )
    if partition_cols:
        kwargs["partition_cols"] = [c for c in partition_cols if c in df.columns]

    wr.s3.to_parquet(**kwargs)
    logger.info("Wrote %d rows to %s (table: %s.%s)", len(df), s3_path, glue_db, table)



# ---------------------------------------------------------------------------
# Iceberg writer via Athena INSERT INTO
# ---------------------------------------------------------------------------
def write_iceberg_via_athena(df: pd.DataFrame, glue_db: str, table: str,
                             include_asset_type: bool = False) -> None:
    """Write rows to an Iceberg table via Athena INSERT INTO statements.
    include_asset_type=True writes the extra asset_type column (used for the staging table);
    default False keeps the original 7-column write for plan_mf_history_v3 (unchanged)."""
    import awswrangler as wr
    import math
    import os

    if df.empty:
        logger.info("No rows to write to %s.%s", glue_db, table)
        return

    workgroup = os.getenv("ATHENA_WORKGROUP", "primary")
    s3_staging = os.getenv("ATHENA_STAGING_S3")

    for col in ["asset_class", "asset_sub_class"]:
        if col not in df.columns:
            df = df.copy()
            df[col] = "PENDING_AI"
    if include_asset_type and "asset_type" not in df.columns:   # blank = not identified from the file
        df = df.copy()
        df["asset_type"] = ""

    # Delete-then-insert per ack_id (idempotency), one ack_id at a time, so a process kill
    # mid-write (e.g. an SSM command timeout) can orphan at most the single ack_id in flight
    # instead of every ack_id in this run -- a batch-wide DELETE followed by a separate
    # batch-wide INSERT loop left every already-deleted-but-not-yet-reinserted ack_id with
    # zero rows if the process died partway through the INSERT batches.
    # Only works for Iceberg/transactional tables; skips silently for plain Hive tables.
    # WRITE_BATCH_DELETE=1 (set by the chunk runner, 2026-11-05): one DELETE for every ack_id
    # up front instead of one per ack_id (each Iceberg DELETE is its own ~10s commit). The
    # chunk runner retries a killed batch and only marks a filing done once its batch exits
    # cleanly, so a filing left empty by a kill is rewritten rather than lost.
    batch_size = 500
    total = 0
    batch_delete = os.getenv("WRITE_BATCH_DELETE", "0") == "1"

    def _delete(id_list):
        delete_sql = f"DELETE FROM {glue_db}.{table} WHERE ack_id IN ({id_list})"
        try:
            delete_qid = wr.athena.start_query_execution(
                sql=delete_sql,
                database=glue_db,
                workgroup=workgroup,
                s3_output=s3_staging,
            )
            wr.athena.wait_query(query_execution_id=delete_qid)
        except Exception as e:
            logger.warning("DELETE skipped for %s.%s ack_id IN (%s) (not a transactional table?): %s",
                           glue_db, table, id_list[:200], e)

    if batch_delete:
        _all = [str(a) for a in df["ack_id"].dropna().unique() if str(a).strip()]
        if _all:
            _delete(", ".join("'" + a.replace("'", "''") + "'" for a in _all))
    for ack_id, group in df.groupby("ack_id", sort=False):
        if pd.isna(ack_id) or not str(ack_id).strip():
            continue
        if not batch_delete:
            _delete("'" + str(ack_id).replace("'", "''") + "'")

        group_total = len(group)
        for start in range(0, group_total, batch_size):
            batch = group.iloc[start:start + batch_size]
            values_parts = []
            for _, row in batch.iterrows():
                def q(v):
                    if v is None:
                        return "NULL"
                    try:
                        if math.isnan(float(v)):
                            return "NULL"
                    except (TypeError, ValueError):
                        pass
                    return "'" + str(v).replace("'", "''") + "'"

                amt = row.get("plan_investment_amt")
                try:
                    _a = float(amt)
                    # DECIMAL(18,2) overflows ~1e16; null obvious overflow/garbage
                    # and use fixed-point (no exponent) formatting for valid values.
                    amt_sql = "NULL" if (math.isnan(_a) or abs(_a) >= 1e15) else ("%.2f" % _a)
                except (TypeError, ValueError):
                    amt_sql = "NULL"

                _vals = [
                    q(row.get("ack_id")),
                    q(row.get("raw_entity_name")),
                    q(row.get("raw_sponsor_name")),
                    amt_sql,
                    q(row.get("asset_class", "PENDING_AI")),
                    q(row.get("asset_sub_class", "PENDING_AI")),
                    q(row.get("validation_status", "UNVALIDATED")),
                ]
                if include_asset_type:
                    _vals.append(q(row.get("asset_type", "")))
                else:
                    # Legacy direct write (no staging table): the staging+routing path
                    # resolves sponsors in SQL via _mf_sponsor_case_sql; this path has no
                    # SQL SELECT to attach that to, so mirror it in Python here instead --
                    # same canon.json, same coalesce(raw_sponsor_name, raw_entity_name)
                    # input, so MF rows land pre-matched regardless of which write path ran.
                    _sponsor_input = row.get("raw_sponsor_name") or row.get("raw_entity_name")
                    _match = _mf_sponsor_match(_sponsor_input)
                    _canonical, _token = _match if _match else (None, None)
                    _vals += [
                        q(_canonical),
                        q("MATCHED" if _canonical else "UNMATCHED"),
                        ("CAST(0.90 AS decimal(5,4))" if _canonical else "NULL"),
                        q(_token),
                        q("canon.json" if _canonical else None),
                        q("LOW" if _canonical else None),
                        q("canon_brand_regex_v1" if _canonical else None),
                        "current_timestamp",
                        ("false" if _canonical else "true"),
                    ]
                values_parts.append("(" + ", ".join(_vals) + ")")

            _cols = ("ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt, "
                     "asset_class, asset_sub_class, validation_status")
            if include_asset_type:
                _cols += ", asset_type"
            else:
                _cols += (", normalized_sponsor_name, sponsor_match_status, sponsor_match_confidence, "
                          "sponsor_match_token, sponsor_match_source, sponsor_match_risk_level, "
                          "sponsor_matched_by, sponsor_cleaned_at, needs_sponsor_cleaning_flag")
            sql = "INSERT INTO {}.{} ({}) VALUES {}".format(glue_db, table, _cols, ", ".join(values_parts))
            query_id = wr.athena.start_query_execution(
                sql=sql,
                database=glue_db,
                workgroup=workgroup,
                s3_output=s3_staging,
            )
            wr.athena.wait_query(query_execution_id=query_id)
            total += len(batch)
            logger.info("Inserted %d rows for ack_id=%s into Iceberg %s.%s", len(batch), ack_id, glue_db, table)

    logger.info("Wrote %d rows to Iceberg table %s.%s", total, glue_db, table)


def write_validation_summary_via_athena(df: pd.DataFrame, glue_db: str, table: str) -> None:
    """Write ack-level validation summary rows to an Iceberg table via Athena."""
    import awswrangler as wr
    import math
    import os

    if df.empty:
        logger.info("No validation summary rows to write to %s.%s", glue_db, table)
        return

    workgroup = os.getenv("ATHENA_WORKGROUP", "primary")
    s3_staging = os.getenv("ATHENA_STAGING_S3")

    ack_ids = df["ack_id"].dropna().unique().tolist()
    if ack_ids:
        ids_sql = ", ".join("'" + str(a).replace("'", "''") + "'" for a in ack_ids)
        delete_sql = f"DELETE FROM {glue_db}.{table} WHERE ack_id IN ({ids_sql})"
        try:
            delete_qid = wr.athena.start_query_execution(
                sql=delete_sql,
                database=glue_db,
                workgroup=workgroup,
                s3_output=s3_staging,
            )
            wr.athena.wait_query(query_execution_id=delete_qid)
            logger.info(
                "Deleted existing validation summary rows for %d ack_ids from %s.%s",
                len(ack_ids), glue_db, table,
            )
        except Exception as exc:
            logger.warning(
                "DELETE skipped for validation summary %s.%s: %s",
                glue_db, table, exc,
            )

    batch_size = 500
    total = len(df)
    for start in range(0, total, batch_size):
        batch = df.iloc[start:start + batch_size]
        values_parts = []
        for _, row in batch.iterrows():
            def q(v):
                if v is None:
                    return "NULL"
                try:
                    if math.isnan(float(v)):
                        return "NULL"
                except (TypeError, ValueError):
                    pass
                return "'" + str(v).replace("'", "''") + "'"

            def n(v):
                try:
                    return "NULL" if v is None or math.isnan(float(v)) else str(float(v))
                except (TypeError, ValueError):
                    return "NULL"

            values_parts.append(
                "({}, {}, {}, {}, {}, {}, {}, {}, {})".format(
                    q(row.get("ack_id")),
                    q(row.get("plan_id")),
                    n(row.get("extracted_amt_mutual_funds")),
                    n(row.get("reference_amt_mutual_funds")),
                    n(row.get("difference_amt")),
                    n(row.get("difference_pct")),
                    q(row.get("validation_status")),
                    q(row.get("gap_reason")),
                    q(row.get("run_ts")),
                )
            )

        sql = (
            "INSERT INTO {}.{} "
            "("
            "ack_id, plan_id, extracted_amt_mutual_funds, reference_amt_mutual_funds, "
            "difference_amt, difference_pct, validation_status, gap_reason, run_ts"
            ") VALUES {}".format(glue_db, table, ", ".join(values_parts))
        )
        query_id = wr.athena.start_query_execution(
            sql=sql,
            database=glue_db,
            workgroup=workgroup,
            s3_output=s3_staging,
        )
        wr.athena.wait_query(query_execution_id=query_id)
        logger.info(
            "Inserted validation summary rows %d-%d into Iceberg %s.%s",
            start, start + len(batch), glue_db, table,
        )

    logger.info("Wrote %d validation summary rows to %s.%s", total, glue_db, table)

def _mf_sponsor_tokens() -> List[Tuple[str, str]]:
    """Flatten canon.json into (token, canonical) pairs for MF sponsor
    matching, longest token first so a specific brand (e.g. "FIDELITY
    INSTITUTIONAL") wins over a shorter one it happens to contain, when both
    would otherwise match the same CASE expression's WHEN order."""
    lookup = _load_canon_lookup()  # {UPPER token/alias/canonical: canonical}
    pairs = [(tok, canon) for tok, canon in lookup.items() if tok]
    pairs.sort(key=lambda p: -len(p[0]))
    return pairs


_mf_sponsor_patterns_cache: Optional[List[Tuple["_re.Pattern", str, str]]] = None


def _mf_sponsor_patterns() -> List[Tuple["_re.Pattern", str, str]]:
    """Compile _mf_sponsor_tokens() once into (pattern, token, canonical)
    triples, for the legacy direct-write path below where rows are built as
    literal Python values rather than a SQL SELECT -- keeps that path's
    matching behavior identical to _mf_sponsor_case_sql without re-deriving
    canon.json or recompiling a regex per row."""
    global _mf_sponsor_patterns_cache
    if _mf_sponsor_patterns_cache is not None:
        return _mf_sponsor_patterns_cache
    patterns = [(_re.compile(r"\b" + _re.escape(token.lower()) + r"\b"), token, canonical)
                for token, canonical in _mf_sponsor_tokens()]
    _mf_sponsor_patterns_cache = patterns
    return patterns


def _mf_sponsor_match(name: str) -> Optional[Tuple[str, str]]:
    """Python-side mirror of _mf_sponsor_case_sql's matching: returns
    (canonical, matched_token) for the first canon.json brand found in
    `name`, or None. Used by write_iceberg_via_athena's legacy direct-write
    path (no HOLDINGS_STAGING_TABLE), where _route_mf_from_staging's SQL
    CASE approach doesn't apply."""
    text = (name or "").strip().lower()
    if not text:
        return None
    for pat, token, canonical in _mf_sponsor_patterns():
        if pat.search(text):
            return canonical, token
    return None


def _mf_sponsor_groups() -> List[Tuple[str, str, List[str]]]:
    """Group _mf_sponsor_tokens() by canonical: one entry per canonical
    (~152) instead of one per token (526). A CASE with a WHEN branch per
    token throws Athena's INTERNAL_ERROR_QUERY_ENGINE past ~400 branches
    (confirmed empirically: 400 runs fine, 450 fails) -- 526 tokens collapse
    to ~152 canonicals, comfortably under that ceiling, by combining each
    canonical's tokens into one regexp_like alternation per branch. Groups
    are ordered by their longest token descending (tokens within a group are
    already longest-first from _mf_sponsor_tokens(), so each group's first
    token is its longest), preserving the original longest-token-wins
    precedence at the canonical level. Returns (canonical, representative_
    token, tokens) triples -- representative_token (the group's own longest
    token) stands in for sponsor_match_token, which can no longer name the
    exact token that matched once multiple tokens share a branch."""
    groups: Dict[str, List[str]] = {}
    for token, canonical in _mf_sponsor_tokens():  # already longest-first
        groups.setdefault(canonical, []).append(token)
    ordered = sorted(groups.items(), key=lambda kv: -len(kv[1][0]))
    return [(canonical, tokens[0], tokens) for canonical, tokens in ordered]


def _mf_sponsor_case_sql(column: str, return_token: bool = False) -> str:
    """Build a CASE expression matching canon.json brand tokens, word-boundary,
    against `column` (the caller passes coalesce(raw_sponsor_name,
    raw_entity_name) -- raw_sponsor_name comes from the filing PDF's
    issuer_name and is sometimes blank, in which case the fund's own name is
    the next-best signal of its sponsor). Mirrors _alt_manager_case_sql's
    mechanism (canon.json-driven CASE) but one WHEN branch per canonical via
    _mf_sponsor_groups(), not one per token -- see that function's docstring
    for why. return_token=True builds the parallel CASE that returns each
    group's representative token (for sponsor_match_token) instead of the
    canonical name."""
    lines = ["CASE"]
    for canonical, rep_token, tokens in _mf_sponsor_groups():
        alts = "|".join(_re.escape(t.lower()).replace("'", "''") for t in tokens)
        val = (rep_token if return_token else canonical).replace("'", "''")
        lines.append(f"        WHEN regexp_like(lower(trim({column})), '\\b({alts})\\b') THEN '{val}'")
    lines.append("        ELSE NULL END")
    return "\n".join(lines)


def _mf_mmf_plan_sql(glue_db: str) -> str:
    """SQL predicate on staging alias s: the row is a plan-registered money market fund
    (MF_MMF_NAME_PLANS) the MF router must skip."""
    if not MF_MMF_NAME_PLANS:
        return "false"
    parts = [f"(s.ack_id IN (SELECT ack_id FROM {glue_db}.plan_asset_allocation WHERE plan_id = '{p}')"
             f" AND regexp_like(lower(trim(s.raw_entity_name)), '{rx}'))"
             for p, rx in sorted(MF_MMF_NAME_PLANS.items())]
    return "(" + " OR ".join(parts) + ")"


def _alt_skip_name_sql(glue_db: str) -> str:
    """SQL predicate on staging alias s: the row is a plan-registered non-alt holding
    (ALT_SKIP_NAME_PLANS) the alt router's keyword/brand/sponsor passes must skip."""
    if not ALT_SKIP_NAME_PLANS:
        return "false"
    parts = [f"(s.ack_id IN (SELECT ack_id FROM {glue_db}.plan_asset_allocation WHERE plan_id = '{p}')"
             f" AND regexp_like(lower(trim(s.raw_entity_name)), '{rx}'))"
             for p, rx in sorted(ALT_SKIP_NAME_PLANS.items())]
    return "(" + " OR ".join(parts) + ")"


def _route_mf_from_staging(glue_db: str, staging_table: str, target_table: str, ack_ids: list) -> None:
    """Populate the MF table from staging: only rows whose file-derived asset_type is an MF type.
    Deletes the run's acks from target first (idempotent), then inserts the MF subset, now
    including the canon.json-driven sponsor-cleaning columns (normalized_sponsor_name,
    sponsor_match_status/confidence/token/source/risk_level/matched_by/cleaned_at,
    needs_sponsor_cleaning_flag) so MF rows arrive pre-matched at load time instead of
    needing a cleanup pass later."""
    import awswrangler as wr
    import os
    if not ack_ids:
        return
    wg = os.getenv("ATHENA_WORKGROUP", "primary")
    s3 = os.getenv("ATHENA_STAGING_S3")
    ids = ", ".join("'" + str(a).replace("'", "''") + "'" for a in ack_ids)
    mf = ", ".join("'" + t + "'" for t in sorted(MF_ASSET_TYPES))
    excl = ", ".join("'" + t + "'" for t in sorted(MF_ROUTING_EXCLUDE_NAMES))

    mmf = _mf_mmf_plan_sql(glue_db)
    sponsor_input = "coalesce(raw_sponsor_name, raw_entity_name)"
    mgr_case = _mf_sponsor_case_sql(sponsor_input, return_token=False)
    token_case = _mf_sponsor_case_sql(sponsor_input, return_token=True)

    insert_sql = """
        INSERT INTO {gd}.{tt} (
            ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt,
            asset_class, asset_sub_class, validation_status,
            normalized_sponsor_name, sponsor_match_status, sponsor_match_confidence,
            sponsor_match_token, sponsor_match_source, sponsor_match_risk_level,
            sponsor_matched_by, sponsor_cleaned_at, needs_sponsor_cleaning_flag
        )
        WITH staged AS (
            SELECT *,
                {mgr_case} AS _norm_mgr,
                {token_case} AS _norm_token
            FROM {gd}.{st} s
            WHERE ack_id IN ({ids}) AND lower(trim(asset_type)) IN ({mf})
              AND lower(trim(raw_entity_name)) NOT IN ({excl})
              AND NOT {mmf}
        )
        SELECT
            ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt,
            asset_class, asset_sub_class, validation_status,
            _norm_mgr AS normalized_sponsor_name,
            CASE WHEN _norm_mgr IS NOT NULL THEN 'MATCHED' ELSE 'UNMATCHED' END AS sponsor_match_status,
            CASE WHEN _norm_mgr IS NOT NULL THEN CAST(0.90 AS decimal(5,4)) ELSE NULL END AS sponsor_match_confidence,
            _norm_token AS sponsor_match_token,
            CASE WHEN _norm_mgr IS NOT NULL THEN 'canon.json' ELSE NULL END AS sponsor_match_source,
            CASE WHEN _norm_mgr IS NOT NULL THEN 'LOW' ELSE NULL END AS sponsor_match_risk_level,
            CASE WHEN _norm_mgr IS NOT NULL THEN 'canon_brand_regex_v1' ELSE NULL END AS sponsor_matched_by,
            current_timestamp AS sponsor_cleaned_at,
            CASE WHEN _norm_mgr IS NULL THEN true ELSE false END AS needs_sponsor_cleaning_flag
        FROM staged
    """.format(gd=glue_db, tt=target_table, st=staging_table, ids=ids, mf=mf, excl=excl,
               mgr_case=mgr_case, token_case=token_case, mmf=mmf)

    stmts = [
        f"DELETE FROM {glue_db}.{target_table} WHERE ack_id IN ({ids})",
        insert_sql,
    ]
    for sql in stmts:
        qid = wr.athena.start_query_execution(sql=sql, database=glue_db, workgroup=wg, s3_output=s3)
        wr.athena.wait_query(query_execution_id=qid)
    logger.info("Routed MF rows %s -> %s for %d acks", staging_table, target_table, len(ack_ids))


# A re-run replaces a filing's staging rows and its plan_mf_history_v3 rows
# wholesale, so a worse extraction silently overwrote a better one: between
# 2026-10-18 and 2026-10-21 US Steel's 198 staged bonds came back untyped and
# Liberty Mutual's Treasury futures came back as mutual funds, with nothing to
# stop either write. A filing is now held (left as it is) when its new rows
# would hold fewer rows, fewer dollars or fewer TYPED dollars than what is
# stored, or would put its mutual fund total further from the certified
# amt_mutual_funds. REGRESSION_GUARD=0 turns the check off; REGRESSION_ALLOW_ACKS
# (comma-separated) lets named filings through when a drop is intended.
# Held only below 70% of what is stored (2026-10-21).
_REGRESSION_DROP = 0.30
# A typed-dollar drop holds only when the dollars that lost their type are
# material to the filing: over 1% of its larger total, new or stored. Halliburton's
# stable value master trust (2026-11-16) was held because its one stored row, a
# CUSIP misread as $935,908, was typed and the correct rerun's $402.6M sits in
# "Value of Interest in Master Trusts", which carries no type.
_REGRESSION_TYPED_MATERIAL = 0.01


def _regression_holds(glue_db: str, staging_table: str, target_table: str,
                      combined: "pd.DataFrame", reference: dict, tolerance: float) -> dict:
    """{ack_id: reason} for filings whose new rows would replace better stored ones."""
    import awswrangler as wr
    import os
    if os.getenv("REGRESSION_GUARD", "1") == "0" or combined.empty:
        return {}
    allow = {a.strip() for a in os.getenv("REGRESSION_ALLOW_ACKS", "").split(",") if a.strip()}
    acks = [a for a in combined["ack_id"].dropna().unique().tolist() if a not in allow]
    if not acks:
        return {}
    ids = ", ".join("'" + str(a).replace("'", "''") + "'" for a in acks)
    mf = ", ".join("'" + t + "'" for t in sorted(MF_ASSET_TYPES))
    sql = f"""
        SELECT 'stg' AS src, ack_id, count(*) AS n,
               sum(TRY_CAST(plan_investment_amt AS double)) AS v,
               sum(CASE WHEN trim(coalesce(asset_type, '')) <> ''
                        THEN TRY_CAST(plan_investment_amt AS double) ELSE 0 END) AS typed
        FROM {glue_db}.{staging_table} WHERE ack_id IN ({ids}) GROUP BY ack_id
        UNION ALL
        SELECT 'mf', ack_id, count(*), sum(TRY_CAST(plan_investment_amt AS double)), 0
        FROM {glue_db}.{target_table} WHERE ack_id IN ({ids}) GROUP BY ack_id
    """
    try:
        old = wr.athena.read_sql_query(sql=sql, database=glue_db, workgroup=os.getenv("ATHENA_WORKGROUP", "primary"),
                                       s3_output=os.getenv("ATHENA_STAGING_S3"), ctas_approach=False)
    except Exception:
        # a guard that cannot read the stored rows must not let the write through blind
        logger.exception("regression guard could not read stored rows; holding all %d acks", len(acks))
        return {a: "guard could not read stored rows" for a in acks}
    stored = {(r.src, r.ack_id): r for r in old.itertuples(index=False)}

    new = combined.assign(_v=pd.to_numeric(combined["plan_investment_amt"], errors="coerce").fillna(0.0),
                          _t=combined["asset_type"].fillna("").astype(str).str.strip())
    holds = {}
    for ack, g in new.groupby("ack_id"):
        if ack in allow:
            continue
        n, v = len(g), float(g["_v"].sum())
        typed = float(g.loc[g["_t"] != "", "_v"].sum())
        mf_new = float(g.loc[g["_t"].str.lower().isin(MF_ASSET_TYPES), "_v"].sum())
        s = stored.get(("stg", ack))
        if s is not None and s.n:
            keep = 1 - _REGRESSION_DROP
            if n < s.n * keep:
                holds[ack] = f"staging rows {s.n} -> {n}"
            elif (s.v or 0) > 0 and v < s.v * keep:
                holds[ack] = f"staging ${s.v:,.0f} -> ${v:,.0f}"
            elif ((s.typed or 0) > 0 and typed < s.typed * keep
                  and s.typed - typed > _REGRESSION_TYPED_MATERIAL * max(v, s.v or 0)):
                holds[ack] = f"typed staging ${s.typed:,.0f} -> ${typed:,.0f}"
            if ack in holds:
                continue
        m = stored.get(("mf", ack))
        cert = float((reference.get(ack) or {}).get("amt_mutual_funds") or 0)
        if m is not None and cert > 0:
            mf_old = float(m.v or 0)
            if abs(mf_new - cert) > abs(mf_old - cert) + tolerance * cert:
                holds[ack] = f"MF ${mf_old:,.0f} -> ${mf_new:,.0f} vs certified ${cert:,.0f}"
    for ack, why in sorted(holds.items()):
        logger.warning("REGRESSION HOLD %s: %s (stored rows kept; REGRESSION_ALLOW_ACKS to override)", ack, why)
    return holds


# ---------------------------------------------------------------------------
# Alternatives routing (real estate / private credit / private equity /
# infrastructure / hedge fund). Unlike the MF router, this does NOT trust the
# file-derived asset_type field to identify matches -- it's unreliable/
# inconsistent for non-MF rows. Classification is keyword-matched against
# raw_entity_name instead. Inclusion-only: a row with no keyword match is left
# in staging untouched, same as any other unrouted non-MF/non-CIT row -- there
# is no catch-all bucket here.
# ---------------------------------------------------------------------------

# (keyword, asset_type, asset_class, confidence, classification_method).
# HIGH-tier phrases are listed before MEDIUM-tier ones and a CASE takes the
# first match, so a specific phrase always wins over a shorter/more ambiguous
# one regardless of category.
ALT_FUND_PATTERNS: List[Tuple[str, str, str, str, str]] = [
    ("private equity fund", "Private Equity Fund", "Private Equity", "HIGH", "keyword:private_equity_fund"),
    ("private equity partners", "Private Equity Fund", "Private Equity", "HIGH", "keyword:private_equity_partners"),
    ("buyout fund", "Private Equity Fund", "Private Equity", "HIGH", "keyword:buyout_fund"),
    ("venture capital fund", "Private Equity Fund", "Private Equity", "HIGH", "keyword:venture_capital_fund"),
    ("private credit fund", "Private Credit Fund", "Private Credit", "HIGH", "keyword:private_credit_fund"),
    ("direct lending fund", "Private Credit Fund", "Private Credit", "HIGH", "keyword:direct_lending_fund"),
    ("senior secured loan fund", "Private Credit Fund", "Private Credit", "HIGH", "keyword:senior_secured_loan_fund"),
    ("real estate investment trust", "Real Estate Fund", "Real Estate", "HIGH", "keyword:reit_full"),
    ("real estate fund", "Real Estate Fund", "Real Estate", "HIGH", "keyword:real_estate_fund"),
    ("infrastructure fund", "Infrastructure Fund", "Infrastructure", "HIGH", "keyword:infrastructure_fund"),
    ("hedge fund", "Hedge Fund", "Hedge Fund", "HIGH", "keyword:hedge_fund"),
    # Prudential's Property Investment Separate Account, filed as a separate
    # account, CCT, LP or blank ("CF PRUDENTIAL PRISA SA", "PRISA III FUND LP");
    # ~$2.9B of staging rows matched no rule (2026-10-18).
    ("prisa", "Real Estate Fund", "Real Estate", "HIGH", "keyword:prisa"),
    ("private equity", "Private Equity Fund", "Private Equity", "MEDIUM", "keyword:private_equity"),
    ("buyout", "Private Equity Fund", "Private Equity", "MEDIUM", "keyword:buyout"),
    ("venture capital", "Private Equity Fund", "Private Equity", "MEDIUM", "keyword:venture_capital"),
    ("private credit", "Private Credit Fund", "Private Credit", "MEDIUM", "keyword:private_credit"),
    ("direct lending", "Private Credit Fund", "Private Credit", "MEDIUM", "keyword:direct_lending"),
    ("senior loan", "Private Credit Fund", "Private Credit", "MEDIUM", "keyword:senior_loan"),
    ("mezzanine debt", "Private Credit Fund", "Private Credit", "MEDIUM", "keyword:mezzanine_debt"),
    ("real estate", "Real Estate Fund", "Real Estate", "MEDIUM", "keyword:real_estate"),
    ("infrastructure", "Infrastructure Fund", "Infrastructure", "MEDIUM", "keyword:infrastructure"),
]

# Rollup/pointer line items -- same trap as MF_ROUTING_EXCLUDE_NAMES above, on the
# alternatives side. A Schedule H line like "Limited Partnerships and Other Private
# Equity See Appendix X" is a POINTER to an itemized appendix elsewhere in the filing,
# not a real single holding -- but it contains "private equity" (a MEDIUM-tier keyword
# above), so the router auto-classified and loaded it as one $14.58B "fund" (Western
# Conference of Teamsters, ack_id 20250930114328NAL0016441459001; found 2026-09-20,
# fixed via a one-off manual DELETE + hand-decomposition of the appendix at the time --
# see project_dcio_alternatives_router memory). "See Appendix"/"See Attached"/"See
# Schedule" phrasing is bounded and never occurs inside a real fund name (same
# reasoning as junk_detect.py's "Fidelity Mutual funds - see attachment" entry and
# MF_ROUTING_EXCLUDE_NAMES's "see attached"), so it's safe to exclude unconditionally
# rather than case-by-case. This router is raw-SQL and never calls junk_detect (same
# caveat as MF_ROUTING_EXCLUDE_NAMES above), so the guard is applied directly in
# _route_alternatives_from_staging's WHERE clause.
ALT_ROLLUP_POINTER_REGEX = r"see\s+appendix|see\s+attach(ed|ment)?\b|see\s+schedule\b"

# Reliable, well-populated literal asset_type values that belong to other
# routers -- excluded here so alternatives never collides with MF or the two
# dominant, unambiguous CIT literal values. NOT a full CIT taxonomy: the long
# tail of asset_type strings is too inconsistent to trust for anything beyond
# these two, which is exactly why this router keys off raw_entity_name instead.
ALT_EXCLUDED_ASSET_TYPES = MF_ASSET_TYPES | frozenset({
    "common/collective trust fund", "commingled fund",
})

# Asset-type strings that reliably indicate an individual public security (a
# stock or ETF ticker) rather than a fund holding. Confirmed against real
# false positives sampled from production staging: "Invesco Senior Loan Etf"
# and "Vanguard Real Estate ETF" filed as exchange-traded funds, "Sterling
# Infrastructure Inc" filed as common stock -- all caught by the loose
# MEDIUM-tier keywords ("real estate", "infrastructure", "senior loan"). This
# is a different bar than ALT_EXCLUDED_ASSET_TYPES above: it's not used to
# identify what a row IS (asset_type is too unreliable for that), only to
# veto a keyword match on the narrow set of security types that can never be
# an alternative-fund unit. It's a partial mitigation, not a full fix --
# asset_type is often NULL/inconsistent for the same security across rows, so
# some public-security noise still gets through; that's why manual_review_
# required stays hardcoded true for every routed row in this first version.
ALT_NOISE_ASSET_TYPES = frozenset({
    "common stock", "employer stock", "exchange traded funds", "stocks",
})

# Keyword pass only (added 2026-10-14): a bond-typed row with no fund marker is
# an issuer's note, not a fund unit, when only a loose keyword matched it --
# Alexandria Real Estate Equities, South Bow/XPLR/LBJ Infrastructure, muni
# infrastructure revenue bonds (160 rows / ~$80M live). Not in
# ALT_NOISE_ASSET_TYPES because the debt carve-out routes bond-typed manager
# notes on purpose, and not applied to PE/buyout/venture/hedge names: filers
# heading-type real LPs as bonds ("JPG Peg Global Private Equity VIII").
ALT_KEYWORD_BOND_KEEP_REGEX = r"private\s+equity|buyout|venture|hedge"

# Staging asset_type values that route to alternatives on their own, with no
# name/brand/sponsor match needed -> asset_sub_class (added 2026-10-12). Set
# from the section heading by a parser we trust, e.g. the deterministic
# Schedule 4i parser's "Absolute return" -> hedge fund and "Private
# Investments" -> partnership interest (Mayo Pension Plan 2025). Lowest-
# priority pass: a row any other pass claims keeps that pass's more specific
# sub-class. "Private Investments" is generic on purpose -- the source mixes
# PE/real estate/infrastructure/credit LPs under one heading.
ALT_ROUTED_ASSET_TYPES: Dict[str, str] = {
    "hedge fund": "Hedge Fund",
    "partnership interest": "Private Investments",
    # Added 2026-10-13: the Schedule H line 1c(5) "Partnership/joint venture
    # interests" category, as filers and the cleaner label it. $38B sat unrouted
    # in staging under these two values (IUOE 210 rows = exactly its certified
    # amt_joint_venture of $5,085M).
    "joint venture": "Private Investments",
    "partnership/joint venture interest": "Private Investments",
}

# Block-list for the asset_type pass (added 2026-10-13). A filer's asset_type
# is trusted, but the line it sits on isn't always a holding: $14.3B of the
# ~$107B staged under ALT_ROUTED_ASSET_TYPES was carry/total lines, public
# stocks (e.g. Liberty Media/Thermo Fisher typed 'joint venture'), Treasuries
# and CIT/separate-account lines. No fund-marker requirement here: hedge fund
# and offshore names (SEI HDG SPC $6.0B, Farallon, Elliott, Brevan Howard)
# often carry none, and that gate would drop ~$33B of real holdings.
ALT_ASSET_TYPE_CARRY_REGEX = (
    r"^\s*(sub-?\s*)?totals?\b|\btotals?\s+(united|investments?)|"
    r"brought\s+forward|\bforwarded\b|^\s*see\s+attach"
)
# ALT_BRAND_NOISE_REGEX minus '%': real fund names carry fee/ownership
# percentages ("... Fund IV B, SCSp 0.86% ownership"); Treasuries are caught
# by the other-router regex instead.
ALT_ASSET_TYPE_NOISE_REGEX = (
    r"\bsr\.?\s+unsecured\b|\bcallable\s+notes?\b|\bdue\s+\d|"
    r"\bcorp\.?\s+debt\b|\bcorporate\s+(bond|debt)\b|\bcom\b|\badr\b|"
    r"\bcusip\b|\bsedol\b|\bnew\s+issue\b|\bcorporation\b\s*$"
)
ALT_ASSET_TYPE_OTHER_ROUTER_REGEX = (
    r"\btreas(ury)?\b|\bseparate\s+account\b|\bcit\b|\bcommingled\b|\bcollective\b"
)
# Public company name: ends in Corp/Inc/PLC (incl. a glued suffix like
# "CHARLES SCHWAB CORPTHE" or "LIBERTY MEDIA CORPLIBERTY FOR"). Applied only
# when the name has no fund marker, so "Marshall Wace Funds PLC" survives.
ALT_ASSET_TYPE_STOCK_REGEX = (
    r"(\bcorp[a-z]{0,8}(\s+\w{1,4})?|\binc\.?|\bplc|\bincorporated)\s*$"
)
ALT_PRIVATE_STAKE_REGEX = r"\bcommon\b|\bpreferred\b"
ALT_PRIVATE_STAKE_EXCLUDE_REGEX = (
    r"\d+\.\d+\s*%|\bdd\s+\d|\badrs?\b|\bbonds?\b|\bnotes?\b|\bdebentures?\b|\bwarrants?\b|\brights?\b"
)
ALT_ASSET_TYPE_FUND_MARKER_REGEX = (
    r"\b(l\.?p\.?|llc|funds?|fd|partners?|partnership|trust|ltd|joint\s+venture|"
    r"jv|capital|feeder|offshore|reif|spc|scsp|limited\s+partnership)\b"
)

# Row + plan rules for the asset_type pass (jv_rules_v1, added 2026-10-13).
# Worked out by hand on JV-gap bucket 1 (2,378 typed-but-unrouted rows, 41
# plans) and backfilled there as manual:jv_rules_v1:<rule> (378 rows/$3.44B);
# the same rules now run here so a re-route regenerates (and dedupes against)
# those rows. Rule ids land in classification_method as asset_type:<type>:<rule>.
#   R00 amt <= 0                       -> skip
#   R01 total/carry/adjustment line    -> skip (entity or sponsor)
#   R02 same amount already routed     -> skip (within max($1, 0.01%))
#   R03 same normalized name routed    -> skip
#   R04 entity is a category label, sponsor is a real fund name -> route as sponsor
#   R05 label with no usable sponsor   -> skip (needs re-extraction)
#   R06 cash / individual security / block-list term, with no strong alt marker -> skip
#   R07 long-only strategy (index, bond, equity fund, CIT...), even LP-wrapped -> hold
#   R08 strong alt marker              -> route
#   R09 weak marker (Ltd/LLC/Fund/class) or no evidence -> route
#   R10 partnership-interest-typed stock name (direct private / co-invest stake:
#       "Illumio Inc. Common Stock USD", "A2 BIOTHERAPEUTICS,INC") that isn't a
#       bond / ADR / warrant / cash line -> route like R09, but only under P3
#       (added 2026-10-18; Hartford, Co-Op)
# Plan level, against Sch H line 1c(5) plan_asset_allocation.amt_joint_venture
# ("cert"), where alt = JV-typed rows other passes already hold:
#   P0 >= half the plan's candidates (min 4) are R06 -> R09 held (schedule typed JV
#      by heading inheritance, so the typing is worthless)
#   P1 alt + R04/R08 + R09 > 110% cert_x -> R09 held, where cert_x = cert + Sch H
#      other investments + real estate (filers book LP interests on either line:
#      McKinsey $11.9B other / $0 JV, Boeing, GE; added 2026-10-18)
#   P2 removed 2026-10-20: it promoted R07 holds to fill a plan's cert JV gap, which
#      routed long-only funds the filer booked on the JV line (Parametric Defense
#      Equity $148M, LSV / First Eagle / GQG equity, FTSE RAFI index, high-yield bond
#      LPs; ~$1.95B). A row now routes on its own name or not at all.
#   P3 R10 held when the ack has no plan_asset_allocation row, or P0 / P1 holds
#      (R10 counts as weak in P1), so a mistyped public-stock section can't route
# P1 is skipped when the ack has no plan_asset_allocation row.
ALT_JV_TOTAL_REGEX = (
    r"\b(sub)?total\b|brought\s+forward|carried\s+forward|balance\s+forward|"
    r"fair\s+value\s+adj|^\s*(net\s+)?(unrealized|accrued)|grand\s+total"
)
# Whole name is only category words ("Partnership/Joint Venture Interests",
# "Limited Partnership Units 1,234") or blank; or one of the label phrases.
ALT_JV_LABEL_REGEX = (
    r"^[^a-z]*((partnerships?|joint|ventures?|interests?|limited|lp|llc|llp|units?|and|"
    r"companies|liability|other|ownership|of|in|hedge|funds?|na|n|a|investments?|shares)"
    r"\b[^a-z]*)*$|^\s*(ownership\s+interest|[\d,.]+\s+units?\b|partnership\s+interests?\s+n/?a)"
)
# Plan-specific label rows (2026-12-10). These filings print one Schedule H
# category label as the name of every JV holding and the real fund name in
# the sponsor column. For the plans listed here only: a row whose name matches
# the plan's label regex is a label row (routed under its sponsor name, R04),
# and the asset_type pass's held-by-name / held-by-norm check keys it on
# label + sponsor, not the label alone. Without this, one sponsor-pass row named
# with the label marked every other label row in the filing HELD (UAW GM:
# 36 rows / $3.9B dropped, e.g. New Mountain Finance SLF I, Comvest BDC).
# Add a plan only after checking its PDF. plan_id -> label regex (lowercased name).
ALT_LABEL_SPONSOR_PLANS: Dict[str, str] = {
    "900424876-504": r"^partnership/joint venture interests$",   # UAW GM Retirees Medical
    "900424876-502": r"^partnership/joint venture interests$",   # UAW Ford Retirees Medical
    "900424876-503": r"^partnership/joint venture interests$",   # UAW Chrysler Retirees Medical
    "042103594-002": r"^partn\./joint venture interests$",       # MIT Basic Retirement Plan
}
# Staging asset_types the asset_type pass never routes for these plans (2026-12-10).
# UAW GM/Ford/Chrysler: every JV holding is on the label line (typed joint
# venture); rows typed "partnership interest" are bonds/loans the PDF prints as
# "Loan" (munis, CMOs, PRPM 144A, term loans: GM 539 rows / $641M). The plan-level
# P1 cap had blocked them only while label rows were miscounted as held.
ALT_SKIP_TYPES_PLANS: Dict[str, Tuple[str, ...]] = {
    "900424876-504": ("partnership interest",),
    "900424876-502": ("partnership interest",),
    "900424876-503": ("partnership interest",),
}
# Plans whose schedule prints the asset type on every row, read by a plan-registered
# parser that already drops total lines (2026-12-11). Rows of these staging types
# route on the printed type: the name rules (R01 total word, R06 security/noise,
# R07 long-only) are skipped; the HELD / R02 / R03 dedupes still apply.
# Medtronic Retirement Plan Master Trust (type_label_totals): "Partnership Units"
# on Rimrock High Income Fd Shadow ($91.4M, R07 "high income") and Oaktree EMG
# Mkts Debt Total Return Fd Cayman LP ($29.2M, R01 "total"). Add a plan only
# after checking its PDF. plan_id -> staging asset_types (lowercased).
# 3M Employee Retirement Income Plan 2025 (typed_maturity_rate, pp.118-121): the
# "Total partnership/joint venture interest" section is $2,165,986,859 = cert JV and
# staging's 114 partnership-interest rows tie to it; the name rules dropped A & Q
# Diversified Neutral Alpha ($248.8M), Blue Water Energy 1-A, SOF-11 and VantagePoint
# 2006 ($134.9M left out in all, 2026-12-11).
# UC Health Retirement Plan (colon_heading_totals, p.23): "Alternative investments:"
# $163,293,773 = cert JV, incl. LGIMA Long Duration US Credit Fund LLC ($118.6M) and
# Altrinsic International Equity Collective Fund, which R07 (long-only) would drop
# (2026-12-11).
ALT_PRINTED_TYPE_PLANS: Dict[str, Tuple[str, ...]] = {
    "410793183-008": ("partnership interest",),
    "410417775-002": ("partnership interest",),
    "311435820-006": ("partnership interest",),
}
ALT_JV_CASH_REGEX = r"^\s*cash\b|\bcash\s+held\b|\bcash\s+equivalents?\b"
ALT_JV_SECURITY_REGEX = (
    r"\btreasury\b|\bt-?bills?\b|\bstrips?\b|\bnotes?\s+\d|\d+\.\d+\s*%|\bdd\s+\d|"
    r"\bcorp(oration)?\s*(com|the)?\s*$|\binc\.?\s*(com)?\s*$|\bcom\s*$|[a-z0-9&.]\s+co\s*(/the)?\s*$|\badr\b|\bplc\s*$|"
    r"\bholdings?\s+(inc|ltd|plc)\b|\bsciences?\s+(inc|ltd)\b|\btreas\b|government\s+(and\s+)?agency|"
    r"\bforeign\s+stock\b|\bshs\b|\bgrp\s+ltd\b|"
    r"\bcorporate\s+(stock|bonds?)\b|\bpreferred\b|\bcommon\b|"
    # Bank time deposits ("MIZUHO BANK LTD NEW YORK BRANCH"), short-Treasury
    # repo legs ("912803FY4 BASEC RE"), agency / 144A paper and junk lines that
    # an alt-table sample turned up (330 rows deleted 2026-10-18). Bank-loan
    # funds and LPs ("First Eagle Bank Loan Select Fund") still pass.
    r"\b(bank|banque|landesbank|handelsbanken|swedbank)\b(?!.*\b(loans?|funds?|l\.?\s?p\.?|partners)\b)|"
    r"\btime\s+deposits?\b|\btriparty\b|\b144a\b|\bbasec\b|\bpvtpl\b|\bfnr\b|\bdtd\b|"
    r"\bnotes?\s+receivable\b|interest\s+and\s+dividends|^\s*none\s*$|"
    r"^\s*\d{1,3}(,\d{3})+(\.\d+)?\s+[a-z]|^\s*\d*\.\d+\s+[a-z]"
)
# A maturity date marks a security only when the name isn't a fund vintage
# ("Coliseum Capital 12/31/20 Fund Ltd", "Hudson Bay Fund Class 01/01/24").
ALT_JV_DATE_REGEX = r"\d{2}/\d{2}/\d{2,4}"
ALT_JV_DATE_FUND_REGEX = r"\b(funds?|class|series|ltd)\b"
# Custodian suffix on LP interests ("SUN CAPITAL PARTNERS VII LP COMMON STOCK",
# "ASTORG VII COMMON STOCK EUR"); dropped for rule evaluation when what's left
# carries a strong marker, so real stocks ("NVA HOLDINGS COMMON") still hold.
# "com" added 2026-10-18: "BLUE TORCH CREDIT OPPORTUNITIES I LP COM USD" ($4.3M)
# was held by the com noise term.
ALT_JV_CUSTODIAN_SUFFIX_REGEX = r"\s+(pooled\s+)?(common|com)(\s+(stock|stk|s))?(\s+[a-z]{3})?\s*$"
ALT_JV_STRONG_REGEX = (
    r"\bl\.?\s?p\.?\b|\blimited\s+partnership|\bpartners\b|\boffshore\b|\bcayman\b|\bspc\b|segregated\s+portfolio|"
    r"\bventure|\bhedge|private\s+(equity|credit|debt|markets)|\bcapital\s+(partners|fund|opportunit)|\bopportunit|"
    r"\bmezzanine\b|\bsecondar|\bcrossroads\b|\bco-?invest|\bmulti-?strat|\bmacro\b|\babsolute\s+return|"
    r"\binfrastructure\b|\binfra\b|\bfund\s+[ivx]+\b|\bfund\s+\d+\b|\b[ivx]+\s+(a\s+)?l\.?p\b|\bscsp\b|"
    r"\bdirect\s+lending\b|\bcredit\s+(fund|solutions|opportunit)|\bproperty\s+fund\b|\breal\s+estate\s+fund\b|"
    r"\bindustrial\s+(value\s+)?fund\b|\bcatastrophe\b|\blongevity\b|"
    # JPMorgan Strategic Property Fund, filed as "JPMCB SPF" (Shell Pension, $120M);
    # without it the JPMCB long-only marker holds the row at R07.
    r"\bspf\b|strategic\s+prop|\blong[\s/-]*short\b|\bfarmland\b|\btimberland\b|"
    # Alt funds whose names carry a long-only term, routed by P2 until it was
    # dropped (2026-10-20): Magnitude Inst (hedge FoF, $104M), ABS Direct Equity
    # (long/short), Windjammer Senior Equity (PE), "MONROE ENGINEERING EQUITY CO-I".
    r"\bmagnitude\s+inst|\babs\s+direct\s+equity\b|\bwindjammer\b|\bco-i\s*$"
)
# Fund vintage numeral (DYAL IV, KAREP VI, Cerberus Inst RE Ptnr III, JPMorgan
# Corp Finance Instl Investors V LLC). Strong unless the name is a hard long-only
# vehicle (index / CIT / collective / mutual / money market / bond), and share
# class / series numerals are dropped first.
ALT_JV_VINTAGE_REGEX = (
    r"\b(ii|iii|iv|vi|vii|viii|ix|xi|xii|xiii|xiv|xv|xvi|xvii|xviii|xix|xx)\b|"
    r"\b[a-z]{3,}\s+[vx](\s+(llc|l\.?\s?p\.?))?\s*$"
)
ALT_JV_VINTAGE_DROP_REGEX = r"\b(class|series|tier|share|shares)\s+[a-z0-9]+\b"
ALT_JV_HARD_LONG_ONLY_REGEX = (
    r"\bindex\b(?!\s+(vent|origin))|\bcit\b|collective|\bmutual\b|\bmoney\s+market|\bcore\s+(fixed|bond|plus)|"
    r"\bfixed\s+income\b|\bbond\s+fund\b"
)
# Legal-form words operating companies use too (Wave Life Sciences Ltd).
ALT_JV_WEAK_REGEX = r"\bltd\.?\b|\blimited\b|\bllc\b|\bclass\s+[a-z0-9]+\b|\bfund\b"
# Strong markers that are only the wrapper (LSV International Equity Fund LP):
# with a long-only term present, a strong marker must survive their removal.
ALT_JV_LP_WRAPPER_REGEX = r"\bl\.?\s?p\.?\b|\blimited\s+partnership|\bpartners\b|\bclass\b"
ALT_JV_LONG_ONLY_REGEX = (
    r"\bindex\b(?!\s+(vent|origin))|\bstock\s+index\b|\bcore\s+(fixed|bond|plus)|\bfixed\s+income\b|\bbond\s+fund\b|"
    r"\b(n\.?a\.?)\s*$|\bcit\b|collective|\bjpmcb\b|-i\s*$|\binstl?\b|\bmutual\b|\bmoney\s+market|"
    r"\bintermediate\s+duration\b|\bgold\s+fund\b|\bequity\s+(fund|fnd|long\s+only|ext)|\beq\s+fnd\b|"
    r"\bhigh\s+(yield|income)\b|\bemerging\s+markets?\s+(equity|bond|eq)\b|\bstock\s*-?\s*i?\b\s*$|"
    r"\bbank\s+loan\s+fund\b|\bmulti-?asset\s+credit\b"
)
# LP funds a custodian types as common stock (added 2026-10-18): "GROSVENOR
# INSTITUTIONAL PARTNERS LP COMMON STOCK" $286M, "HIPEP VII PARTNERSHIP FUND
# LP", "KAYNE PARTNERS FUND IV QP LP" -- 605 staging rows / $6.2B no pass
# claimed, since ALT_NOISE_ASSET_TYPES vetoes the name passes and pass 5 only
# read ALT_ROUTED_ASSET_TYPES. Such a row joins pass 5 as a partnership
# interest when, after the custodian suffix, it has an LP fund form and no
# public-security, listed-LP (MLPs, Ares Management LP, VICI Properties LP
# bonds) or long-only term ("WCM FOCUSED INTERNATIONAL GROWTH FUND LP",
# "DRZ EMERGING MARKETS LP") without an alt term.
ALT_STOCK_LP_COMMON_SUFFIX_REGEX = r"\s+(pooled\s+)?common(\s+(stock|stk|s))?(\s+[a-z]{3})?\s*$"
ALT_STOCK_LP_SUFFIX_REGEX = (
    r"\s+(corporate\s+stock(\s+(common|pfd))?|common\s+stock(\s+usd)?|limited\s+partner|equity\s+securities)\s*$"
)
ALT_STOCK_LP_FORM_REGEX = (
    r"\bl\.?\s?p\.?\b|limited\s+partner|\boffshore\b|\bfeeder\b|\bonshore\b|\bspc\b|\bscsp\b|"
    r"\b(fund|fd)\s+([ivx]+|\d+)\b|\b(property|realty|real\s+estate)\s+(fund|fd|account)\b|\bpartners\s+[ivx]+\b|"
    r"\bventure\s+(cap|partners|fund)|\bventures?\s+[ivx]+\b"
)
ALT_STOCK_LP_EXCLUDE_REGEX = (
    r"\bsr\.?\s+unsecured\b|\bcallable\b|\bdue\s+\d|\bcom\b|\badr\b|\bcusip\b|\b144a\b|\bsecured\b|\bguar\b|"
    r"\bnotes?\b|\bpool\b|\bgnma\b|\btsy\b|\btreas|\besop\b|stock\s+fund|\binc\b|\bnv\b|\bplc\b|\bcorp\b|"
    r"shares\s+of|\bmlp\b|pipeline|midstream|\bunits?\b|ltd\s+part|\bcl\s+a\s+com|\d+\.\d+\s*%?\s*$|\d{2}/\d{2}\b|"
    r"\bbonds?\b|shipbuilding|\bsh\s+ben\b|\bmanagement\s+l\.?\s?p\b|\btxo\b|williams\s+partners|vici\s+properties|"
    r"american\s+homes|federal\s+realty|self-?direct|\boffshore\s+(ltd|engineering|nv|asa)\b|\bbw\s+offshore|\bclo\b|"
    r"\bindex\b|\bmoney\s+market|\bcit\b|collective|energy\s+transfer|\bmplx\b|plains\s+(all|gp)|\bholdings\b|"
    # 2026-11-24 preview: listed companies whose legal name ends in LP, and
    # their bonds ("WESTERN GAS PARTNERS LP 4.75% 08-15-2028", "PVTPL SUNOCO
    # LP"). "GLP CAPITAL PARTNERS IV-A LP" is a private fund and stays.
    r"\d+(\.\d+)?\s*%|\d{2}-\d{2}-\d{2,4}\b|\bpvtpl\b|\bdtd\b|vornado|simon\s+prop|prologis|extra\s+space|"
    r"sunoco|western\s+gas|enbridge|sabra\s+health|glp\s+capital\s+(l\.?\s?p\b|lp/)|jutal|nes\s+global"
)
ALT_STOCK_LP_LONG_ONLY_REGEX = (
    r"\b(growth|value|smid|small\s*cap|mid\s*cap|large\s*cap|core\s+equity|international\s+equity|"
    r"emerging\s+markets?|equity\s+income)\b"
)
ALT_STOCK_LP_ALT_REGEX = (
    r"private|opportunit|credit|hedge|special\s+sit|distress|mezz|secondar|venture|buyout|co-?invest|infrastructure|"
    r"property|realty|real\s+estate|multi-?strat|absolute|alpha|\b(fund|fd)\s+([ivx]+|\d+)\b|\b[ivx]+\s+(a\s+)?l\.?\s?p"
)

# Words dropped before comparing names for R03 / the sponsor-echo check.
ALT_JV_NORM_STOPWORDS_REGEX = (
    r"\b(l\.?\s?p|ltd|limited|llc|inc|the|fund|class|series|plan|offshore|international|intl|"
    r"partnership|partnerships|interests?|units?|cf|sub)\b"
)

# Real estate funds (pass 6, added 2026-10-21). Filers' "real estate" heading
# types every row under it alike: pooled funds ("PRIME PROPERTY FUND LLC",
# "PRISA III FUND LP", "RREEF AMERICA REIT II"), directly owned buildings
# ("1001 COLUMBIA AVE DIRECT DEAL", "CAST IRON LOFTS"), listed stocks and,
# under heading inheritance, Treasuries and Apple. $18.5B of such staging rows
# sat in no history table. Only the pooled funds route here; direct property
# and stocks are out of scope for now (user, 2026-10-21), and real estate
# collective trusts ("CF JPMCB STRATEGIC PROPERTY FUND") belong in
# plan_cit_history, so they are left for that table. A row any of passes 1-5
# claims, or already in plan_cit_history / plan_mf_history_v3 for the filing
# (by name or amount), is skipped.
ALT_RE_FUND_ASSET_TYPE_REGEX = r"^\s*real\s+estate"
ALT_RE_FUND_REGEX = (
    r"\bfund\b|\bfd\b|\bfds\b|\bl\.?\s?p\.?\b|\blp\b|\bpartners\b|\bpartnership\b|\bcore\s+plus\b|\bvalue[- ]add|"
    r"\bopen[- ]end|\bfeeder\b|\bprisa\b|\binvestors\s+[ivx]+\b|\b(reit|trust|fund|partners|investors)\s+[ivx]+\b|"
    r"\b[ivx]+\s+l\.?p\b|\binstitutional\b|\bseries\b|\bclass\s+[a-z]\b|\breal\s+estate\s+account\b|\bsep(arate)?\s+acc"
)
# named real estate fund programs that often carry no fund word
ALT_RE_FUND_KNOWN_REGEX = (
    r"\bprisa\b|prime\s+property|harrison\s+st|lion\s+industrial|clarion|nuveen|usaa\s+eagle|"
    r"bell\s+institutional|blackstone\s+property|\bara\s+core|indure|rreef\s+(america|core|u\.?s\.?|property)|"
    r"\bamb\s+inst|heitman|invesco\s+(us\s+)?(real|core|income)|trumbull\s+property|"
    r"morgan\s+stanley\s+prime|principal\s+(u\.?s\.?\s+)?property|\bcbre\b|\bbgo\b|\bbentall|lasalle\s+(property|income)|"
    r"\bintercontinental\b|\bstockbridge|american\s+core\s+realty|american\s+strategic\s+value|\bsmart\s+markets|"
    r"\bkkr\s+real|\bstarwood|\bbreit\b|carlyle\s+property|\bgreystar|\bpgim\s+real|metlife\s+core|\bjamestown|"
    r"angelo\s+gordon|\bwalton|berkeley\s+partners|\bavanti\b|\bwoodbourne"
)
ALT_RE_FUND_EXCLUDE_REGEX = (
    # bonds, notes, futures
    r"\d+(\.\d+)?\s*%|\bdue\b|\bnotes?\b|\bnts\b|\bbds?\b|\btreas|\bfutures?\b|\b144a\b|callable|"
    r"\bsr\.?\s+(unsec|notes?|sec)|\bdeb\b|\d{2}/\d{2}/\d{2,4}|\b\d{8}\b|\bmtg\b|\bgnma\b|\bfnma\b|\bfhlmc\b|"
    # insurance contracts / fiduciary lines, decided case by case
    r"\bins(urance)?\s+co|\binsurance\b|pension\s+realty|fiduciary|"
    # collective trusts -> plan_cit_history. A custodian's "CF" prefix is no sign
    # of one: it tags private funds ("CF RREEF AMERICA REIT II", "CF PRUDENTIAL
    # PRISA II") and mutual funds alike, so those rows read on the name after it.
    r"\bjpmcb\b|collective|commingled|group\s+trust|\bcit\b|\bctf\b|common\s+trust|building\s+investment\s+trust|"
    # JPMCB's commingled pension trusts, often filed without the bank prefix
    r"\bsspf\b|j\.?\s*p\.?\s*morgan\s+(strategic|special|ssp)|special\s+situation\s+property"
)
# a property-level holding a custodian suffixes "OPEN-END FUND USD"
# ("EWA DORAL OWNER, LLC OPEN-END FUND USD")
ALT_RE_FUND_PROPERTY_REGEX = r"\bllc\b|\bowner\b|\bjv\b|\binvestor\b"
# a long-only/cash fund under a real estate heading
ALT_RE_FUND_NON_RE_REGEX = (
    r"stockplus|\bbd\b|\bbond\b|\bequity\b|\bindex\b|treasury|\bgovt\b|money\s+market|\bstif\b|short\s+term"
)
ALT_RE_FUND_RE_WORD_REGEX = r"real|realty|propert|reit"
# a listed company: routes only with a known program name or a hard fund word
ALT_RE_FUND_STOCK_REGEX = (
    r"\binc\b|\bcorp\b|\bcom\b|\bcl\s+[a-z]\b|\bpar\b|\bshs\b|\bsh\s+ben|\bplc\b|\bltd\b|\badr\b|\bco\b|"
    r"\bn\.?v\.?$|\bs\.?a\.?$|\bag\b|\bdkk|\bcorporation\b"
)
ALT_RE_FUND_HARD_REGEX = r"\bfund\b|\bl\.?\s?p\.?\b|\bpartners\b"


def _alt_re_fund_sql(expr: str) -> str:
    """True when lower-cased, space-collapsed expr reads as a real estate fund
    (see ALT_RE_FUND_REGEX)."""
    known = f"regexp_like({expr}, '{ALT_RE_FUND_KNOWN_REGEX}')"
    return (
        f"(({known} OR regexp_like({expr}, '{ALT_RE_FUND_REGEX}'))"
        f" AND NOT regexp_like({expr}, '{ALT_RE_FUND_EXCLUDE_REGEX}')"
        f" AND NOT (regexp_like({expr}, 'open-end') AND regexp_like({expr}, '{ALT_RE_FUND_PROPERTY_REGEX}'))"
        f" AND NOT (regexp_like({expr}, '{ALT_RE_FUND_NON_RE_REGEX}')"
        f" AND NOT regexp_like({expr}, '{ALT_RE_FUND_RE_WORD_REGEX}'))"
        f" AND NOT (regexp_like({expr}, '{ALT_RE_FUND_STOCK_REGEX}') AND NOT {known}"
        f" AND NOT regexp_like({expr}, '{ALT_RE_FUND_HARD_REGEX}')))"
    )


# Rows the router can regenerate on a re-route: its own pass methods, plus any
# override-table method on a row still present in staging. Everything else in
# the target (e.g. manual:appendix_x_decomposition rows typed from a filing
# appendix that staging never sees) is kept by the DELETE and the re-insert
# skips names it already holds -- see _alt_route_delete_sql (2026-10-13).
ALT_ROUTER_METHOD_REGEX = r"^(keyword:|asset_type:|debt_carveout|manual:brand_match:|manual:sponsor_brand_match:|re_fund:)"

# Override rows whose classification_method matches this apply to their own
# ack_id only (2026-12-01). The override table is otherwise matched by value on
# (raw_entity_name, raw_sponsor_name) across every filing. Rows proven from one
# filing's PDF (a partnership heading on the printed page, or a user-approved
# L.P. fund name) must not route the same name in filings nobody checked: the
# 2026-12-01 list's names also sit in 795 other filings ($15.7B not routed).
# Loaded by src/load_alt_overrides.py.
ALT_OVERRIDE_ACK_SCOPED_REGEX = r"^manual:(pdf_heading_evidence|lp_name)_"

# Lines that are never a holding, whatever pass or override matched them
# (2026-12-02 alt-table audit, $6.1B over 45 rows): repo legs ("CITIGROUP REPO"
# $3.5B at IBEW 103), roll-forward lines ("BEGINNING MARKET VALUE"), total /
# subtotal lines with "Total" mid-name ("Partnership/Joint Venture Interests
# Global Region - USD Total", "Real Estate Partnerships Total"), receivables and
# pending subscriptions, and cash vehicles (STIF, T-bills, money market,
# government obligation funds, "Bridgewater Short Term Investment Fund II").
# "Total" followed by a strategy word is a fund name and passes (Apollo Total
# Return, NIS Total Absolute Return, Blackstone Total Alternatives, Lux Total
# Opportunities). Matched on raw_entity_name, lower-cased. Applied to every
# routed row (all_rows) and by the guarded DELETE, so a re-route also clears
# such rows kept from earlier runs or the override table.
ALT_NON_HOLDING_REGEX = (
    r"\brepo\b|\brepurchase\s+agree|\b(beginning|ending)\s+(market\s+)?values?\b|"
    r"\b(sub-?\s*)?totals?\b(?!\s+(return|absolute|alternatives?|opportunit|income|credit|yield|value))|"
    r"\breceivables?\s*(for\b|/|subscription)|\breceivables?\s*$|\bsubscriptions?\s+receivable|"
    r"\bstif\b|short[\s-]*term\s+invest(ment)?s?\s+(fund|port|ii|trust)|\bt-?\s?bills?\b|"
    r"money\s+market|\bgov(ernment|t)?\.?\s+obligations?\s+fund|"
    # (2026-12-09) derivative lines: cleared swaps in the "IRS USD R F" / "CDS USD R V" custody format,
    # swaptions, named inflation / rate / TRS / CDS / currency swaps, exchange futures ("... FUTURE CME EXP",
    # "EURO-BUND FUTURE JUN25", "FUT CALL"). 124 rows / $790M in 6 filings on 2026-12-09. Fund collateral
    # accounts ("Blackstone REP X Collateral Account") are holdings and are not matched.
    r"\b(irs|cds)\s+[a-z]{3}\s+r\s+[fv]\b|\bswaptions?\b|"
    r"\b(inflation|interest\s+rate|total\s+return|credit\s+default|currency)\s+swaps?\b|"
    r"\bfutures?\s+(cme|cbt|cbot|dbt|exp|[a-z]{3}\d{2})\b|\bfut\s+(call|put)\b"
)


# Public / long-only fund lines that are not alternatives (2026-12-14, user-approved after the
# DC alt-table review): listed real estate securities funds (Principal RE Securities SA-Z,
# Cohen & Steers, DFA, Nuveen, DWS RREEF RE Securities), real estate index funds (Vanguard /
# Fidelity / BlackRock RE index), real estate mutual-fund share classes (R6 / Admiral / Class I)
# and Empower model portfolios. 2,025 rows / $1.70B on 2026-12-14 ($1.07B on latest DC filings).
# Applied like ALT_NON_HOLDING_REGEX (final insert filter + guarded DELETE), on the lower-cased,
# space-collapsed name. ALT_PUBLIC_FUND_PRIVATE_REGEX keeps private funds whose names share
# the words: real estate secondaries abbreviated "SEC" (NB Real Estate Sec Opp, Partners Group
# RE Sec 2009 LP), KKR RE Securities Dislocation co-invest, Starwood REIT class shares (BREIT).
ALT_PUBLIC_FUND_REGEX = (
    r"real\s*estate\s*sec(urities|s)?\b|\bre\s+secs?\b|cohen\s*&?\s*steers.*real\s*estate|"
    r"real\s*estate.*cohen\s*&?\s*steers|real\s*estate\s+(idx|index)\b|\breit\s+(idx|index)\b|"
    r"real\s*estate\b.*\b(r6|class\s+r\d|admiral|investor\s+shares|class\s+[aciy]|inst(l|itutional)?\s+(cl|class|shares))\b|"
    r"\bempower\s+(conservative|moderate|aggressive|moderately\s+\w+)\s+model\b"
)
ALT_PUBLIC_FUND_PRIVATE_REGEX = (
    r"dislo|opportunit|\bopp\b|co-?invest|secondar|\bsec\s+20\d\d|partners\s+group|ptnrs\s+gr|\bopco\b|"
    r"\bl\.?\s?p\.?\s*$|\boff(shore)?\s+(fd|fund)|starwood|\bbreit\b|income\s+trust|recovery|non-?traded"
)
# TIAA Real Estate Account (2026-12-14, user-approved): a daily-valued, daily-liquid insurance
# company separate account -- real estate exposure, but not a private fund. It stays in the alt
# table under its own sub-class so consumers can include or exclude it; asset_class stays
# 'Real Estate'. Matches every filer spelling ("TIAA REAL ESTATE POOLED", "TIAACREF TIAA REAL
# ESTATE ACCOUNT NR", "COLLEGE RETIREMENT EQUITIES FUND ... TIAA REAL ESTATE") and the bare
# "REAL ESTATE ACCOUNT" line (all 66 such rows are TIAA-sponsored). 1,557 rows / $8.74B.
ALT_TIAA_RE_REGEX = (
    r"\btiaa\b.*real\s*estate|\btiaa-?cref\b.*real\s*estate|tiaacref.*real\s*estate|^\s*real\s+estate\s+account\b"
)
ALT_TIAA_RE_SUBCLASS = "Daily-valued real estate account (TIAA)"


def _alt_norm_name_sql(column: str = "raw_entity_name") -> str:
    return f"regexp_replace(lower(coalesce({column}, '')), '\\s+', ' ')"


def _alt_public_fund_sql(column: str = "raw_entity_name") -> str:
    """True when the name is a public / long-only fund line (ALT_PUBLIC_FUND_REGEX)."""
    n = _alt_norm_name_sql(column)
    return (f"(regexp_like({n}, '{ALT_PUBLIC_FUND_REGEX}')"
            f" AND NOT regexp_like({n}, '{ALT_PUBLIC_FUND_PRIVATE_REGEX}'))")


def _alt_tiaa_subclass_update_sql(glue_db: str, target_table: str, ids: str) -> str:
    """Give TIAA Real Estate Account rows their own sub-class (ALT_TIAA_RE_SUBCLASS). Runs after
    the insert, so it also covers kept rows (schedule_d_move, overrides) for the acks."""
    n = _alt_norm_name_sql()
    return f"""
        UPDATE {glue_db}.{target_table} SET asset_sub_class = '{ALT_TIAA_RE_SUBCLASS}'
        WHERE ack_id IN ({ids})
          AND regexp_like({n}, '{ALT_TIAA_RE_REGEX}')
          AND NOT {_alt_public_fund_sql()}
          AND coalesce(asset_sub_class, '') <> '{ALT_TIAA_RE_SUBCLASS}'
    """


def _alt_case_sql(value_index: int) -> str:
    """Build a CASE expression picking ALT_FUND_PATTERNS[*][value_index] for the
    first keyword (index 0) found in raw_entity_name. Generating all four CASEs
    (asset_type/asset_class/confidence/method) from this one function keeps them
    from ever drifting out of sync with each other."""
    lines = ["CASE"]
    for pattern in ALT_FUND_PATTERNS:
        kw = pattern[0].replace("'", "''")
        val = pattern[value_index].replace("'", "''")
        lines.append(f"        WHEN lower(trim(raw_entity_name)) LIKE '%{kw}%' THEN '{val}'")
    lines.append("        ELSE NULL END")
    return "\n".join(lines)


_ALT_INSERT_COLUMNS = (
    "ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt, "
    "asset_sub_class, validation_status, asset_type, classification_confidence, "
    "classification_method, manual_review_required, routed_at, asset_class, "
    "matched_manager_name, manager_match_confidence, manager_match_method"
)


def _alt_manager_lookup_map(glue_db: str, staging_table: str, ids: str, column: str,
                             wg: str, s3: str) -> Dict[Tuple[str, str], str]:
    """Resolve matched_manager_name for the batch's distinct (raw_entity_name,
    raw_sponsor_name) pairs by running the full _alt_manager_case_sql() CASE
    (725 branches across ALT_BRAND_PATTERNS + ALT_MANAGER_ONLY_TERMS) against a
    literal VALUES list instead of a table-scanned column. Athena hits an
    internal complexity ceiling compiling this CASE against a table scan --
    INTERNAL_ERROR_QUERY_ENGINE, confirmed reproducible against the live
    plan_alternatives_history table even at LIMIT 1 -- but the identical CASE
    against a VALUES literal is unaffected (confirmed safe up to at least 209
    rows with all 725 branches, correctly resolving both matches and
    non-matches).

    Keyed by the (entity, sponsor) pair rather than by `column` alone because
    ALT_BRAND_TERM_OVERRIDES conditions are hardcoded to reference
    raw_entity_name literally regardless of which column _alt_manager_case_sql
    is matching against (see _alt_brand_term_cond) -- so the sponsor-name pass's
    result for a given raw_sponsor_name value can still depend on that same
    row's raw_entity_name. Pairing keeps this scoped lookup exactly equivalent
    to running the real CASE row-by-row against the table scan, for both
    passes. Scoping to the batch's own distinct pairs rather than every row
    keeps each lookup query's row count small (a validation run covers one
    batch of filings, not a full-table backfill)."""
    import awswrangler as wr
    import boto3
    pairs_sql = (
        f"SELECT DISTINCT raw_entity_name, raw_sponsor_name FROM {glue_db}.{staging_table} "
        f"WHERE ack_id IN ({ids}) AND {column} IS NOT NULL AND trim({column}) <> ''"
    )
    df = wr.athena.read_sql_query(sql=pairs_sql, database=glue_db, workgroup=wg, s3_output=s3)
    seen = set()
    pairs = []
    for en, sp in zip(df["raw_entity_name"].tolist(), df["raw_sponsor_name"].tolist()):
        key = (
            str(en).strip().lower() if pd.notna(en) else "",
            str(sp).strip().lower() if pd.notna(sp) else "",
        )
        if key not in seen:
            seen.add(key)
            pairs.append(key)
    if not pairs:
        return {}
    manager_case = _alt_manager_case_sql(column)
    result: Dict[Tuple[str, str], str] = {}
    chunk_size = 200

    def _lookup_chunk(chunk):
        values_list = ", ".join(
            "('" + en.replace("'", "''") + "', '" + sp.replace("'", "''") + "')"
            for en, sp in chunk
        )
        lookup_sql = (
            f"SELECT t.raw_entity_name AS _ekey, t.raw_sponsor_name AS _skey, {manager_case} AS _mgr "
            f"FROM (VALUES {values_list}) AS t(raw_entity_name, raw_sponsor_name)"
        )
        # boto3 sessions aren't thread-safe, so each worker gets its own.
        return wr.athena.read_sql_query(sql=lookup_sql, database=glue_db, workgroup=wg, s3_output=s3,
                                        boto3_session=boto3.Session())

    # Chunks run concurrently (2026-11-03): master-trust batches carry tens of
    # thousands of distinct security names, and ~14s per serial 200-row query
    # held the chunk runner's write lock for over an hour. Same queries, same
    # chunk size (the CASE is only proven safe to ~209 VALUES rows), and the
    # pairs are distinct, so the merged result is identical to the serial loop.
    chunks = [pairs[i:i + chunk_size] for i in range(0, len(pairs), chunk_size)]
    workers = max(1, min(int(os.getenv("ALT_MGR_LOOKUP_WORKERS", "8")), len(chunks)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        lookup_dfs = list(pool.map(_lookup_chunk, chunks))
    for lookup_df in lookup_dfs:
        for _, row in lookup_df.iterrows():
            # NULL _mgr (no match) comes back from awswrangler as float NaN, not None --
            # `is not None` doesn't catch it, which would otherwise store the literal
            # string "nan" as a matched_manager_name for every non-matching pair.
            if pd.notna(row["_mgr"]):
                ekey = str(row["_ekey"]).strip().lower()
                skey = str(row["_skey"]).strip().lower()
                result[(ekey, skey)] = str(row["_mgr"])
    return result


def _alt_manager_lookup_values_sql(mapping: Dict[Tuple[str, str], str]) -> str:
    """VALUES-row list for a batch-scoped manager lookup built by
    _alt_manager_lookup_map, meant to be JOINed (not CASE-matched) against
    staging in the main routing query -- see _alt_manager_lookup_map for why
    the lookup itself has to be scoped to the batch's distinct pairs.

    A JOIN against a VALUES-derived table compiles as a runtime hash join
    regardless of row count. A CASE with one WHEN per row does not: each
    WHEN becomes its own branch in the compiled query plan, and a 25-ack_id
    batch alone was enough to resolve so many distinct matched pairs that a
    literal-equality CASE over them hit the exact same Athena complexity
    ceiling (INTERNAL_ERROR_QUERY_ENGINE) that the original unscoped
    725-branch _alt_manager_case_sql() table-scan CASE hit -- shrinking the
    CASE's branch count with scoping and chunking wasn't enough, since the
    ceiling is on total compiled query complexity, not on any one CASE.
    Switching the lookup from a CASE to a JOIN sidesteps that ceiling
    instead of just pushing the branch count down."""
    if not mapping:
        return "(CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR))"
    rows = []
    for (en, sp), manager in mapping.items():
        e = en.replace("'", "''")
        s = sp.replace("'", "''")
        v = manager.replace("'", "''")
        rows.append(f"('{e}', '{s}', '{v}')")
    return ", ".join(rows)


def _route_alternatives_from_staging(glue_db: str, staging_table: str, target_table: str, ack_ids: list) -> None:
    """Populate the alternatives table from staging in a single pass with
    an override lookup plus four match strategies -- override first, then
    phrase, then debt-carveout, then brand, then sponsor -- combined in one
    query so there is no second statement and no ordering dependency between
    them:

    0. Override match (added 2026-09-25, value-keyed 2026-09-25): looks up
       alt_manual_research_overrides, a reference table holding rows whose
       original classification came from one-time manual research
       (classification_method LIKE 'manual:round2_sourced_research',
       'manual:appendix_x_decomposition', 'manual:round3_sponsor_research')
       rather than any of the four reproducible passes below. This exists
       because a full DELETE+INSERT recompute is only as good as what the
       automated passes can currently derive -- a recompute with no override
       table would silently drop any row whose provenance was one-time human
       research never captured as reusable logic (confirmed against a real
       100-ack_id recompute: 12 rows / $297.1M would have been lost without
       it). Takes unconditional top priority: always included for the run's
       ack_ids regardless of what the passes below independently conclude.
       Matched by VALUE on (raw_entity_name, raw_sponsor_name), not by the
       override row's own historical ack_id -- a manually-researched fund
       recurs across many plans' filings over time under many different
       ack_ids, and an ack_id-scoped match only ever helps a re-run of the
       exact filing the research was originally done against, never a new
       one. raw_entity_name alone repeats within an ack_id when filers reuse
       a boilerplate Schedule D label ("Partnership/joint venture interests")
       across many distinct real funds named only in raw_sponsor_name, so
       raw_sponsor_name is part of the key too -- it's what disambiguates the
       boilerplate case correctly (same boilerplate label + same sponsor name
       = same real fund, filed by a different plan). plan_investment_amt and
       ack_id were dropped from the key: they're expected to differ across
       filings of the same fund and were never load-bearing for correctness,
       only for uniqueness within the old snapshot-replay design. The
       4-column tuple this replaces was confirmed unique across all 480
       override rows before this was built.
    1. Phrase match: keyword-matches raw_entity_name against ALT_FUND_PATTERNS
       (real estate / private credit / private equity / infrastructure /
       hedge fund).
    2. Debt carveout (added 2026-09-25): for a handful of managers
       (ALT_MANAGER_DEBT_PATTERNS) whose brand name spans both confirmed
       public debt and equity holdings under one name -- something
       ALT_BRAND_PATTERNS' single static (asset_type, asset_class) per term
       structurally can't express -- routes name-level-confirmed debt rows to
       'Manager Debt Exposure' with a per-row instrument type (Senior Notes/
       CMBS/RMBS/ABS/Corporate Bond), ahead of the generic brand pass so a
       specific debt/equity signal always wins over the coarse brand bucket.
       Excludes rows the phrase pass already claimed, same NOT EXISTS pattern
       as brand match below.
    3. Brand match: for staging rows the phrase and debt-carveout passes
       don't cover (no generic alt-fund phrase in the name, e.g. "AEA
       Investors Fund VII LP"), matches against the ALT_BRAND_PATTERNS
       manager-brand vocabulary instead. Gated tighter than the phrase pass
       (structural marker or trusted asset_type required, extra noise/
       asset_type exclusions) since a bare brand name is a weaker signal than
       an explicit category phrase. Excludes any (ack_id, raw_entity_name)
       already covered by the phrase or debt-carveout pass via a NOT EXISTS
       against those passes' own CTEs, so a name matched by either one never
       also gets a second, weaker-confidence brand row.
    4. Sponsor match (added 2026-09-24, round 3): for rows none of the passes
       above cover -- typically a generic placeholder raw_entity_name
       ("Partnership/joint venture interests", "N/A Limited Partnerships")
       that hides the real manager name in raw_sponsor_name instead --
       reruns the same ALT_BRAND_PATTERNS vocabulary against
       raw_sponsor_name. Confidence is LOW (below brand match's MEDIUM):
       sponsor free text is noisier and, per ALT_SPONSOR_EXCLUDE_REGEX, just
       as likely to name a custodian bank or traditional (non-alternative)
       manager as an alt brand. Also excludes self-referential sponsors
       (sponsor name is just the entity name plus a trailing numeric id, i.e.
       no new information) and anything the phrase, debt-carveout, or brand
       pass already claimed.

    Passes 1-4 each also exclude any staging row already covered by the
    override lookup (same 4-column tuple), so if a future pattern change
    ever makes one of them also match a manually-researched row, the
    override version wins and the automated pass doesn't add a duplicate.

    Non-matching rows are left in staging, not swept into a catch-all bucket.
    Deletes the run's acks from target first (idempotent), then inserts the
    override subset plus all four pattern-matched subsets in one INSERT.
    manual_review_required is unconditionally true for the four pattern
    passes for now: these patterns are unproven against real data, so every
    routed row should get a first look before this flips to a
    confidence-based rule.

    Processes ack_ids in sub-batches of _ALT_ROUTE_CHUNK_SIZE rather than
    one combined query for the whole call: the manager lookup VALUES list
    spliced into combined_sql (see _alt_manager_lookup_values_sql) has one
    row per distinct (raw_entity_name, raw_sponsor_name) pair the batch
    resolves to a manager, and that count scales with how many distinct
    holdings are in scope, not with the fixed ALT_BRAND_PATTERNS vocabulary
    -- a real 150-ack_id batch resolved thousands of pairs and the
    resulting query exceeded Athena's 262144-character query-string limit
    (the same limit class commit 3778b8b fixed for the old, unscoped regex
    CASE). Chunking keeps each individual combined query's embedded lookup
    small regardless of how many ack_ids the caller passes in one call."""
    if not ack_ids:
        return
    chunk_size = int(os.getenv("ALT_ROUTE_CHUNK_SIZE", "") or _ALT_ROUTE_CHUNK_SIZE)
    for i in range(0, len(ack_ids), chunk_size):
        _route_alternatives_chunk(glue_db, staging_table, target_table, ack_ids[i:i + chunk_size])


_ALT_ROUTE_CHUNK_SIZE = 25
_ALT_ROUTE_MAX_SQL_CHARS = 250000  # Athena caps queryString at 262144; keep headroom


def _alt_route_delete_sql(glue_db: str, staging_table: str, target_table: str, ids: str) -> str:
    """DELETE half of the re-route: drop only rows the INSERT below will
    regenerate (ALT_ROUTER_METHOD_REGEX methods, blank methods, and override-
    table methods on rows still in staging). Before 2026-10-13 this deleted
    every row for the acks, which wiped Western Teamsters' 126 hand-typed
    Appendix X rows ($14.58B) on a single re-route."""
    return f"""
        DELETE FROM {glue_db}.{target_table} WHERE ack_id IN ({ids}) AND (
            coalesce(classification_method, '') = ''
            OR regexp_like(classification_method, '{ALT_ROUTER_METHOD_REGEX}')
            OR regexp_like(lower(coalesce(raw_entity_name, '')), '{ALT_NON_HOLDING_REGEX}')
            OR {_alt_public_fund_sql()}
            OR (concat(ack_id, '|', raw_entity_name) IN (
                    SELECT concat(ack_id, '|', raw_entity_name) FROM {glue_db}.{staging_table}
                    WHERE ack_id IN ({ids}))
                AND classification_method IN (
                    SELECT DISTINCT classification_method FROM {glue_db}.alt_manual_research_overrides
                    WHERE classification_method IS NOT NULL))
        )
    """


def _alt_jv_norm_sql(expr: str) -> str:
    """SQL twin of the R03 name normalizer: lower, drop digits and
    ALT_JV_NORM_STOPWORDS_REGEX words, keep letters only."""
    return (
        "trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace("
        f"lower(coalesce({expr}, '')), '[\\d,.]+', ' '), '{ALT_JV_NORM_STOPWORDS_REGEX}', ' '), "
        "'[^a-z]+', ' '), '\\s+', ' '))"
    )


def _alt_jv_strong_sql(expr: str) -> str:
    """Strong alt marker that isn't just an LP wrapper on a long-only strategy,
    or a fund vintage numeral on a name that isn't a hard long-only vehicle."""
    return (
        f"((regexp_like({expr}, '{ALT_JV_STRONG_REGEX}') AND (NOT regexp_like({expr}, '{ALT_JV_LONG_ONLY_REGEX}')"
        f" OR regexp_like(regexp_replace({expr}, '{ALT_JV_LP_WRAPPER_REGEX}', ' '), '{ALT_JV_STRONG_REGEX}')))"
        f" OR (regexp_like(regexp_replace({expr}, '{ALT_JV_VINTAGE_DROP_REGEX}', ' '), '{ALT_JV_VINTAGE_REGEX}')"
        f" AND NOT regexp_like({expr}, '{ALT_JV_HARD_LONG_ONLY_REGEX}')))"
    )


def _alt_asset_type_pass_sql(glue_db: str, source: str, routed_sql: str, vehicle_column_case) -> str:
    """CTEs for the asset_type pass (pass 5) applying the jv_rules_v1 row and
    plan rules documented at ALT_JV_TOTAL_REGEX. Ends in a CTE named
    asset_type_matched_rows with the _ALT_INSERT_COLUMNS.

    source      -- relation with ack_id, raw_entity_name, raw_sponsor_name,
                   plan_investment_amt, validation_status, asset_type, _mgr
    routed_sql  -- SELECT of (ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt) for
                   rows already routed for these acks (other passes + kept rows)
    vehicle_column_case -- callable(column) -> vehicle CASE (_alt_vehicle_case_sql)
    """
    routed_types = ", ".join("'" + t + "'" for t in sorted(ALT_ROUTED_ASSET_TYPES))
    subclass_case = "CASE " + " ".join(
        f"WHEN atype = '{t}' THEN '{c}'" for t, c in sorted(ALT_ROUTED_ASSET_TYPES.items())
    ) + " ELSE NULL END"
    n = "c.nm"
    sp = "lower(c.sponsor_clean)"
    stripped = f"regexp_replace(lower(s.raw_entity_name), '{ALT_JV_CUSTODIAN_SUFFIX_REGEX}', '')"
    noise_types = ", ".join("'" + t + "'" for t in sorted(ALT_NOISE_ASSET_TYPES))
    # "common" suffix only: a trailing "COM" must still hit the exclude list
    # ("ENTERPRISE PRODUCTS PARTNERS LP COM").
    lp_nm = (f"regexp_replace(regexp_replace(lower(s.raw_entity_name), '{ALT_STOCK_LP_COMMON_SUFFIX_REGEX}', ''),"
             f" '{ALT_STOCK_LP_SUFFIX_REGEX}', '')")
    # see ALT_STOCK_LP_FORM_REGEX
    stock_lp = (
        f"(lower(trim(s.asset_type)) IN ({noise_types})"
        f" AND regexp_like({lp_nm}, '{ALT_STOCK_LP_FORM_REGEX}')"
        f" AND NOT regexp_like({lp_nm}, '{ALT_STOCK_LP_EXCLUDE_REGEX}')"
        f" AND NOT (regexp_like({lp_nm}, '{ALT_STOCK_LP_LONG_ONLY_REGEX}')"
        f" AND NOT regexp_like({lp_nm}, '{ALT_STOCK_LP_ALT_REGEX}')))"
    )
    label = lambda x: f"regexp_like({x}, '{ALT_JV_LABEL_REGEX}')"
    # Plan-specific label rows: see ALT_LABEL_SPONSOR_PLANS
    plan_ids = ", ".join("'" + p + "'" for p in sorted(
        set(ALT_LABEL_SPONSOR_PLANS) | set(ALT_SKIP_TYPES_PLANS) | set(ALT_PRINTED_TYPE_PLANS)))
    skip_whens = " ".join(
        f"WHEN '{p}' THEN lower(trim(s.asset_type)) IN ({', '.join(repr(t) for t in ts)})"
        for p, ts in sorted(ALT_SKIP_TYPES_PLANS.items()))
    skip_type = f"coalesce(CASE lp.plan_id {skip_whens} ELSE false END, false)"
    printed_whens = " ".join(
        f"WHEN '{p}' THEN lower(trim(s.asset_type)) IN ({', '.join(repr(t) for t in ts)})"
        for p, ts in sorted(ALT_PRINTED_TYPE_PLANS.items()))
    printed = (f"coalesce(CASE lp.plan_id {printed_whens} ELSE false END, false)"
               if ALT_PRINTED_TYPE_PLANS else "false")

    def plan_label(alias):
        whens = " ".join(f"WHEN '{p}' THEN regexp_like(lower(trim({alias}.raw_entity_name)), '{rx}')"
                         for p, rx in sorted(ALT_LABEL_SPONSOR_PLANS.items()))
        return f"coalesce(CASE lp.plan_id {whens} ELSE false END, false)"

    def name_key(e, sp_, pl):
        return (f"CASE WHEN {pl} THEN concat(lower(trim({e})), '|', lower(trim(coalesce({sp_}, ''))))"
                f" ELSE {e} END")

    def norm_key(e, sp_, pl):
        return (f"CASE WHEN {pl} THEN {_alt_jv_norm_sql('concat(' + e + ', chr(32), coalesce(' + sp_ + ', chr(32)))')}"
                f" ELSE {_alt_jv_norm_sql(e)} END")
    # Trino inlines every CTE reference, and atr_routed re-runs passes 1-4, so
    # it is read exactly once: typed and routed rows share one relation and the
    # by-name / by-norm / by-amount (R02) matches are window lookups over it.
    # Plan totals are windows too, so atr_rule is also read once.
    w = "OVER (PARTITION BY c.ack_id)"
    return f"""
        atr_routed AS ({routed_sql}),
        atr_label_plans AS (
            SELECT DISTINCT ack_id, plan_id FROM {glue_db}.plan_asset_allocation
            WHERE plan_id IN ({plan_ids})
        ),
        atr_typed AS (
            SELECT s.ack_id, s.raw_entity_name, s.raw_sponsor_name, s.plan_investment_amt,
                   s.validation_status, s.asset_type, s._mgr,
                   CASE WHEN {stock_lp} THEN 'partnership interest' ELSE lower(trim(s.asset_type)) END AS atype,
                   CAST(s.plan_investment_amt AS double) AS amt_d,
                   trim(regexp_replace(coalesce(s.raw_sponsor_name, ''), '(\\s+[\\d,.]+)+\\s*$', '')) AS sponsor_clean,
                   {norm_key('s.raw_entity_name', 's.raw_sponsor_name', plan_label('s'))} AS norm,
                   {name_key('s.raw_entity_name', 's.raw_sponsor_name', plan_label('s'))} AS nkey,
                   {plan_label('s')} AS plabel,
                   CASE WHEN {stock_lp} THEN {lp_nm}
                        WHEN {_alt_jv_strong_sql(stripped)} THEN {stripped}
                        ELSE lower(s.raw_entity_name) END AS nm,
                   false AS is_r,
                   {stock_lp} AS stock_lp,
                   {printed} AS printed
            FROM {source} s
            LEFT JOIN atr_label_plans lp ON lp.ack_id = s.ack_id
            WHERE (lower(trim(s.asset_type)) IN ({routed_types}) OR {stock_lp})
              AND NOT {skip_type}
            UNION ALL
            SELECT r.ack_id, r.raw_entity_name, NULL, NULL, NULL, NULL, NULL, NULL,
                   CAST(r.plan_investment_amt AS double), NULL,
                   {norm_key('r.raw_entity_name', 'r.raw_sponsor_name', plan_label('r'))},
                   {name_key('r.raw_entity_name', 'r.raw_sponsor_name', plan_label('r'))},
                   {plan_label('r')}, NULL, true, false, false
            FROM atr_routed r
            LEFT JOIN atr_label_plans lp ON lp.ack_id = r.ack_id
        ),
        atr_flag AS (
            SELECT u.*,
                max(CASE WHEN u.is_r THEN 1 ELSE 0 END) OVER (PARTITION BY u.ack_id, u.nkey) AS by_name,
                max(CASE WHEN u.is_r THEN 1 ELSE 0 END) OVER (PARTITION BY u.ack_id, u.norm) AS by_norm,
                -- nearest routed amount on each side; R02 holds iff either is within tolerance
                last_value(CASE WHEN u.is_r THEN u.amt_d END) IGNORE NULLS OVER (
                    PARTITION BY u.ack_id ORDER BY u.amt_d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS r_lo,
                first_value(CASE WHEN u.is_r THEN u.amt_d END) IGNORE NULLS OVER (
                    PARTITION BY u.ack_id ORDER BY u.amt_d ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS r_hi
            FROM atr_typed u
        ),
        atr_rule AS (
            SELECT c.*, TRY_CAST(a.amt_joint_venture AS double) AS cert,
                -- NULL with cert, so P1 is still skipped where it was
                CASE WHEN TRY_CAST(a.amt_joint_venture AS double) IS NOT NULL THEN
                    TRY_CAST(a.amt_joint_venture AS double)
                    + greatest(coalesce(TRY_CAST(a.amt_other_invest AS double), 0e0), 0e0)
                    + greatest(coalesce(TRY_CAST(a.amt_real_estate AS double), 0e0), 0e0) END AS cert_x,
                CASE
                    -- JV-typed row another pass (or a kept row) already holds by name
                    WHEN c.by_name = 1 THEN 'HELD'
                    WHEN coalesce(c.amt_d, 0) <= 0 THEN 'R00'
                    WHEN NOT c.printed AND (
                      regexp_like({n}, '{ALT_JV_TOTAL_REGEX}') OR regexp_like({sp}, '{ALT_JV_TOTAL_REGEX}')
                      OR regexp_like({n}, '{ALT_ROLLUP_POINTER_REGEX}')
                      OR regexp_like({n}, '{ALT_ASSET_TYPE_CARRY_REGEX}')) THEN 'R01'
                    WHEN abs(c.r_lo - c.amt_d) <= greatest(1e0, 1e-4 * c.amt_d)
                      OR abs(c.r_hi - c.amt_d) <= greatest(1e0, 1e-4 * c.amt_d) THEN 'R02'
                    WHEN length(c.norm) >= 6 AND c.by_norm = 1 THEN 'R03'
                    -- printed type on the row (ALT_PRINTED_TYPE_PLANS)
                    WHEN c.printed THEN 'R08'
                    WHEN ({label(n)} OR c.plabel) AND c.sponsor_clean <> '' AND NOT {label(sp)}
                      AND {_alt_jv_norm_sql('c.sponsor_clean')} <> c.norm
                      AND NOT (regexp_like({sp}, '^[a-z&.\\s]{{2,20}}$')
                               AND regexp_like(trim({sp}), '^\\S+(\\s+\\S+)?$')
                               AND NOT regexp_like({sp}, '{ALT_JV_STRONG_REGEX}')) THEN 'R04'
                    WHEN {label(n)} OR c.plabel THEN 'R05'
                    WHEN c.atype = 'partnership interest'
                      AND (regexp_like({n}, '{ALT_ASSET_TYPE_STOCK_REGEX}')
                           OR regexp_like({n}, '{ALT_PRIVATE_STAKE_REGEX}'))
                      AND NOT regexp_like({n}, '{ALT_JV_CASH_REGEX}')
                      AND NOT regexp_like({n}, '{ALT_ASSET_TYPE_NOISE_REGEX}')
                      AND NOT regexp_like({n}, '{ALT_ASSET_TYPE_OTHER_ROUTER_REGEX}')
                      AND NOT regexp_like({n}, '{ALT_PRIVATE_STAKE_EXCLUDE_REGEX}')
                      AND NOT {_alt_jv_strong_sql(n)} THEN 'R10'
                    WHEN regexp_like({n}, '{ALT_JV_CASH_REGEX}')
                      OR regexp_like({n}, '{ALT_ASSET_TYPE_NOISE_REGEX}')
                      OR (regexp_like({n}, '{ALT_ASSET_TYPE_STOCK_REGEX}')
                          AND NOT regexp_like({n}, '{ALT_ASSET_TYPE_FUND_MARKER_REGEX}'))
                      OR ((regexp_like({n}, '{ALT_JV_SECURITY_REGEX}')
                           OR regexp_like({n}, '{ALT_ASSET_TYPE_OTHER_ROUTER_REGEX}')
                           OR (regexp_like({n}, '{ALT_JV_DATE_REGEX}')
                               AND NOT regexp_like({n}, '{ALT_JV_DATE_FUND_REGEX}')))
                          AND NOT {_alt_jv_strong_sql(n)}) THEN 'R06'
                    WHEN regexp_like({n}, '{ALT_JV_LONG_ONLY_REGEX}') AND NOT {_alt_jv_strong_sql(n)} THEN 'R07'
                    WHEN {_alt_jv_strong_sql(n)} THEN 'R08'
                    ELSE 'R09'
                END AS rule
            FROM atr_flag c
            LEFT JOIN {glue_db}.plan_asset_allocation a ON a.ack_id = c.ack_id
            WHERE NOT c.is_r
        ),
        atr_plan AS (
            -- stock_lp rows sit on the filer's stock line, not its JV line: kept
            -- out of the plan sums the certified-JV checks (P0, P1) read
            SELECT c.*,
                   sum(CASE WHEN c.rule <> 'HELD' AND NOT c.stock_lp THEN 1 ELSE 0 END) {w} AS n_all,
                   sum(CASE WHEN c.rule = 'R06' AND NOT c.stock_lp THEN 1 ELSE 0 END) {w} AS n_sec,
                   sum(CASE WHEN c.rule IN ('R04', 'R08') AND NOT c.stock_lp THEN c.amt_d ELSE 0e0 END) {w} AS strong,
                   sum(CASE WHEN c.rule IN ('R09', 'R10') AND NOT c.stock_lp THEN c.amt_d ELSE 0e0 END) {w} AS weak,
                   sum(CASE WHEN c.rule = 'R07' AND NOT c.stock_lp THEN c.amt_d ELSE 0e0 END) {w} AS held,
                   -- JV money already in the target: held by name, or a duplicate
                   -- (R02/R03) of a routed row -- e.g. an R04 row routed under its
                   -- sponsor's fund name, which no longer matches the label by name
                   sum(CASE WHEN c.rule IN ('HELD', 'R02', 'R03') THEN c.amt_d ELSE 0e0 END) {w} AS alt
            FROM atr_rule c
        ),
        atr_plan_rule AS (
            SELECT p.*,
                   p.n_sec >= 0.5 * p.n_all AND p.n_all >= 4 AS p0,
                   p.cert_x IS NOT NULL AND p.alt + p.strong
                       + CASE WHEN p.n_sec >= 0.5 * p.n_all AND p.n_all >= 4 THEN 0 ELSE p.weak END
                       > 1.1 * p.cert_x AS p1
            FROM atr_plan p
        ),
        atr_final AS (
            SELECT p.*,
                CASE
                    -- the private-stake (R10) promotion is
                    -- for JV-line rows only
                    WHEN p.stock_lp AND p.rule IN ('R07', 'R10') THEN 'R07'
                    WHEN p.rule = 'R09' AND p.p0 THEN 'P0'
                    WHEN p.rule = 'R09' AND p.p1 THEN 'P1'
                    WHEN p.rule = 'R10' AND (p.cert_x IS NULL OR p.p0 OR p.p1) THEN 'P3'
                    ELSE p.rule
                END AS final_rule
            FROM atr_plan_rule p
        ),
        asset_type_matched_rows AS (
            -- 5. asset_type pass: see ALT_ROUTED_ASSET_TYPES / ALT_JV_TOTAL_REGEX
            SELECT
                f.ack_id,
                CASE WHEN f.final_rule = 'R04' THEN f.sponsor_clean ELSE f.raw_entity_name END AS raw_entity_name,
                f.raw_sponsor_name, f.plan_investment_amt,
                {subclass_case} AS asset_sub_class,
                f.validation_status,
                CASE WHEN f.final_rule = 'R04' THEN {vehicle_column_case('f.sponsor_clean')}
                     ELSE {vehicle_column_case('f.raw_entity_name')} END AS asset_type,
                'LOW' AS classification_confidence,
                concat('asset_type:', CASE WHEN f.stock_lp THEN 'stock_lp' ELSE f.atype END, ':', f.final_rule)
                    AS classification_method,
                true AS manual_review_required,
                current_timestamp AS routed_at,
                'Alternatives' AS asset_class,
                f._mgr AS matched_manager_name,
                CASE WHEN f._mgr IS NOT NULL THEN 'HIGH' ELSE NULL END AS manager_match_confidence,
                CASE WHEN f._mgr IS NOT NULL THEN 'brand_regex_v1' ELSE NULL END AS manager_match_method
            FROM atr_final f
            WHERE f.final_rule IN ('R04', 'R08', 'R09', 'R10')
        )"""


def _alt_route_spill_lookups(glue_db: str, insert_sql: str, lookups: list) -> Tuple[str, list]:
    """Swap each non-empty inline lookup (`VALUES <rows>` from
    _alt_manager_lookup_values_sql) in insert_sql for a SELECT from a
    temporary Glue table holding the same (_ekey, _skey, _mgr) rows.
    Returns the rewritten SQL and the (table, s3_path) pairs to drop after."""
    import awswrangler as wr
    import uuid
    s3 = os.getenv("ATHENA_STAGING_S3", "").rstrip("/")
    spilled = []
    for mapping, values_sql in lookups:
        needle = f"VALUES {values_sql}"
        if not mapping or insert_sql.count(needle) != 1:
            continue
        table = f"tmp_alt_mgr_lookup_{uuid.uuid4().hex[:16]}"
        path = f"{s3}/tmp_alt_mgr_lookup/{table}/"
        df = pd.DataFrame(
            [(en, sp, mgr) for (en, sp), mgr in mapping.items()],
            columns=["_ekey", "_skey", "_mgr"],
        ).astype("string")
        wr.s3.to_parquet(df=df, path=path, dataset=True, mode="overwrite",
                         database=glue_db, table=table)
        spilled.append((table, path))
        insert_sql = insert_sql.replace(
            needle, f"SELECT _ekey, _skey, _mgr FROM {glue_db}.{table}")
        logger.info("Alt route lookup of %d rows moved to %s.%s", len(mapping), glue_db, table)
    return insert_sql, spilled


def _route_alternatives_chunk(glue_db: str, staging_table: str, target_table: str, ack_ids: list) -> None:
    """One sub-batch's worth of _route_alternatives_from_staging -- see that
    function's docstring for the full routing logic and why this is chunked."""
    import awswrangler as wr
    import os
    wg = os.getenv("ATHENA_WORKGROUP", "primary")
    s3 = os.getenv("ATHENA_STAGING_S3")
    ids = ", ".join("'" + str(a).replace("'", "''") + "'" for a in ack_ids)
    entity_mgr_map = _alt_manager_lookup_map(glue_db, staging_table, ids, "raw_entity_name", wg, s3)
    entity_mgr_values = _alt_manager_lookup_values_sql(entity_mgr_map)
    vehicle_case = _alt_vehicle_case_sql()
    sponsor_mgr_map = _alt_manager_lookup_map(glue_db, staging_table, ids, "raw_sponsor_name", wg, s3)
    sponsor_mgr_values = _alt_manager_lookup_values_sql(sponsor_mgr_map)
    vehicle_case_sponsor = _alt_vehicle_case_sql("raw_sponsor_name")
    debt_manager_case = _alt_debt_carveout_manager_sql()

    # brand_excluded is a hard, marker-independent block -- reserved for ALT_EXCLUDED_ASSET_TYPES
    # only, since that's the one set that protects against colliding with a DIFFERENT router that
    # already owns those literal asset_type values (MF_ASSET_TYPES -> plan_mf_history_v3;
    # "common/collective trust fund"/"commingled fund" -> plan_cit_history, confirmed 2026-09-25 by
    # sampling both tables against real Boyd Watterson/Harrison Street/Washington Capital rows: 35
    # "mutual fund"-tagged rows and 6+ "common/collective trust fund" rows for these exact ack_ids
    # were already present in those tables, so routing them here too would double-count the same
    # dollars across two target tables. ALT_NOISE_ASSET_TYPES is a different kind of thing -- a
    # heuristic veto against bare public securities that happen to share a brand name or generic
    # fund-type phrase (e.g. "Sterling Infrastructure Inc" filed as common stock), with no other
    # router claiming those asset_type values -- so it's demoted from a hard exclusion to a normal
    # marker requirement for both the phrase pass and the brand pass below: real LP-fund rows
    # mistagged as "common stock"/"bond"/etc. by the filer (same ack_id-and-name evidence as above --
    # 87/99 mislabeled rows carry a clean "LP"/"Fund"/"Trust" structural marker) still route once the
    # marker is present, while a bare match with no marker and no trusted asset_type is still blocked
    # by the marker-or-trusted gate and noise regex below. Originally brand-pass-only; extended to the
    # phrase pass 2026-10-09 after a live staging gap-check found ~$7.1B of real alt-fund holdings
    # (HarbourVest, Carlyle, Brookfield, KKR, Bain, Apollo, Oaktree, Clarion, etc. -- e.g. $1.35B of
    # HarbourVest Buyout/Venture Fund interests under ack_id 20251015155523NAL0005344769001 alone)
    # blocked solely because the filer recorded their asset_type as "common stock"/"bond"/etc. The
    # phrase pass's match signal -- an explicit fund-type phrase like "buyout fund" found directly in
    # raw_entity_name -- is at least as strong as the brand pass's bare brand-name match, so it should
    # never have been held to a stricter (hard-block) asset_type bar than the brand pass.
    brand_excluded = ", ".join("'" + t + "'" for t in sorted(ALT_EXCLUDED_ASSET_TYPES))
    alt_skip_names = _alt_skip_name_sql(glue_db)
    noise_only = ", ".join("'" + t + "'" for t in sorted(ALT_NOISE_ASSET_TYPES))
    trusted = ", ".join("'" + t + "'" for t in sorted(ALT_BRAND_TRUSTED_ASSET_TYPES))
    re_fund_cond = _alt_re_fund_sql("regexp_replace(lower(s.raw_entity_name), '\\s+', ' ')")
    # Pass 5 dedupes against every row the other passes route plus the rows the
    # guarded DELETE kept (manual:*), so a re-route can't double-insert them.
    asset_type_pass = _alt_asset_type_pass_sql(
        glue_db, "entity_mgr_lookup",
        " UNION ALL ".join(
            f"SELECT ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt FROM {cte}"
            for cte in ("override_matches", "phrase_matched_rows", "debt_carveout_matched_rows",
                        "brand_matched_rows", "sponsor_matched_rows")
        ) + f" UNION ALL SELECT ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt"
            f" FROM {glue_db}.{target_table} WHERE ack_id IN ({ids})",
        _alt_vehicle_case_sql,
    ).strip()

    combined_sql = f"""
        WITH override_lookup AS (
            SELECT
                lower(trim(raw_entity_name)) AS entity_key,
                coalesce(lower(trim(raw_sponsor_name)), '') AS sponsor_key,
                asset_sub_class, asset_type, classification_confidence,
                classification_method, manual_review_required, asset_class,
                matched_manager_name, manager_match_confidence, manager_match_method,
                scope_ack,
                row_number() OVER (
                    PARTITION BY lower(trim(raw_entity_name)), coalesce(lower(trim(raw_sponsor_name)), ''), scope_ack
                    ORDER BY routed_at DESC
                ) AS rn
            FROM (
                SELECT *, CASE WHEN regexp_like(coalesce(classification_method, ''), '{ALT_OVERRIDE_ACK_SCOPED_REGEX}')
                               THEN ack_id ELSE '' END AS scope_ack
                FROM {glue_db}.alt_manual_research_overrides
            )
            -- ack-scoped rows only for this run's acks (keeps the lookup small)
            WHERE scope_ack = '' OR scope_ack IN ({ids})
        ),
        override_matches AS (
            SELECT
                s.ack_id, s.raw_entity_name, s.raw_sponsor_name, s.plan_investment_amt,
                o.asset_sub_class, s.validation_status, o.asset_type, o.classification_confidence,
                o.classification_method, o.manual_review_required, current_timestamp AS routed_at,
                o.asset_class, o.matched_manager_name, o.manager_match_confidence, o.manager_match_method
            FROM {glue_db}.{staging_table} s
            JOIN override_lookup o
              ON lower(trim(s.raw_entity_name)) = o.entity_key
             AND coalesce(lower(trim(s.raw_sponsor_name)), '') = o.sponsor_key
             AND o.rn = 1
             AND (o.scope_ack = '' OR o.scope_ack = s.ack_id)
            WHERE s.ack_id IN ({ids})
        ),
        entity_mgr_values(_ekey, _skey, _mgr) AS (
            VALUES {entity_mgr_values}
        ),
        sponsor_mgr_values(_ekey, _skey, _mgr) AS (
            VALUES {sponsor_mgr_values}
        ),
        entity_mgr_lookup AS (
            -- _mgr is needed identically by both phrase_matches and brand_matches
            -- below; computing it once here and reusing it keeps the lookup out of
            -- the combined query twice. Resolved via a JOIN against entity_mgr_values
            -- (this batch's distinct raw_entity_name/raw_sponsor_name pairs, looked up
            -- against the full ~725-branch _alt_manager_case_sql() vocabulary in Python
            -- -- see _alt_manager_lookup_map) rather than embedding that vocabulary as a
            -- CASE run directly against this table-scanned column. Athena's query engine
            -- can't compile a CASE that large against a table scan
            -- (INTERNAL_ERROR_QUERY_ENGINE, confirmed reproducible even at LIMIT 1), and
            -- a literal-equality CASE scoped to just this batch's matched pairs isn't a
            -- fix either -- a 25-ack_id batch alone resolved enough pairs to hit the same
            -- ceiling. A JOIN against a VALUES-derived table compiles as a runtime hash
            -- join independent of row count, which sidesteps the ceiling instead of
            -- trying to stay under it.
            --
            -- _mgr falls back to the raw_sponsor_name lookup (sponsor_mgr_values) when
            -- the raw_entity_name lookup comes back NULL -- a row that classifies via
            -- entity name below (phrase_matches/brand_matches) but whose entity name
            -- doesn't itself contain a manager term still needs its sponsor name
            -- checked, otherwise that lookup (computed for this exact batch) is
            -- silently discarded: sponsor_matches further down only reconsiders rows
            -- that failed phrase/debt/brand matching entirely, so a row that already
            -- classified via entity name never reaches it.
            SELECT
                s.ack_id, s.raw_entity_name, s.raw_sponsor_name, s.plan_investment_amt,
                s.validation_status, s.asset_type,
                coalesce(v._mgr, v2._mgr) AS _mgr
            FROM {glue_db}.{staging_table} s
            LEFT JOIN entity_mgr_values v
              ON lower(trim(s.raw_entity_name)) = v._ekey
             AND coalesce(lower(trim(s.raw_sponsor_name)), '') = v._skey
            LEFT JOIN sponsor_mgr_values v2
              ON lower(trim(s.raw_entity_name)) = v2._ekey
             AND coalesce(lower(trim(s.raw_sponsor_name)), '') = v2._skey
            WHERE s.ack_id IN ({ids})
              AND NOT {alt_skip_names}
        ),
        phrase_matches AS (
            SELECT
                ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt,
                asset_sub_class, validation_status, asset_type,
                classification_confidence, classification_method,
                manual_review_required, routed_at, asset_class,
                _mgr AS matched_manager_name,
                CASE WHEN _mgr IS NOT NULL THEN 'HIGH' ELSE NULL END AS manager_match_confidence,
                CASE WHEN _mgr IS NOT NULL THEN 'brand_regex_v1' ELSE NULL END AS manager_match_method
            FROM (
                SELECT
                    s.ack_id, s.raw_entity_name, s.raw_sponsor_name, s.plan_investment_amt,
                    {_alt_case_sql(2)} AS asset_sub_class,
                    s.validation_status,
                    {vehicle_case} AS asset_type,
                    {_alt_case_sql(3)} AS classification_confidence,
                    {_alt_case_sql(4)} AS classification_method,
                    true AS manual_review_required,
                    current_timestamp AS routed_at,
                    'Alternatives' AS asset_class,
                    s._mgr AS _mgr
                FROM entity_mgr_lookup s
                WHERE (lower(trim(s.asset_type)) IS NULL OR lower(trim(s.asset_type)) NOT IN ({brand_excluded}))
                  AND (
                      lower(trim(s.asset_type)) IS NULL
                      OR lower(trim(s.asset_type)) NOT IN ({noise_only})
                      OR regexp_like(lower(s.raw_entity_name), '{ALT_BRAND_STRUCTURAL_MARKER_REGEX}')
                      OR lower(trim(s.asset_type)) IN ({trusted})
                  )
                  AND NOT (lower(trim(s.asset_type)) = 'bond'
                           AND NOT regexp_like(lower(s.raw_entity_name), '{ALT_BRAND_STRUCTURAL_MARKER_REGEX}')
                           AND NOT regexp_like(lower(s.raw_entity_name), '{ALT_KEYWORD_BOND_KEEP_REGEX}'))
                  AND NOT regexp_like(lower(s.raw_entity_name), '{ALT_BRAND_NOISE_REGEX}')
                  AND NOT regexp_like(lower(s.raw_entity_name), '{ALT_ROLLUP_POINTER_REGEX}')
                  AND NOT EXISTS (
                      SELECT 1 FROM override_matches o
                      WHERE o.ack_id = s.ack_id
                        AND o.raw_entity_name = s.raw_entity_name
                        AND o.raw_sponsor_name IS NOT DISTINCT FROM s.raw_sponsor_name
                        AND o.plan_investment_amt IS NOT DISTINCT FROM s.plan_investment_amt
                  )
            )
        ),
        phrase_matched_rows AS (
            SELECT * FROM phrase_matches WHERE asset_sub_class IS NOT NULL
        ),
        debt_carveout_matches AS (
            SELECT
                ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt,
                asset_sub_class, validation_status, asset_type,
                classification_confidence, classification_method,
                manual_review_required, routed_at, asset_class,
                _mgr AS matched_manager_name,
                CASE WHEN _mgr IS NOT NULL THEN 'HIGH' ELSE NULL END AS manager_match_confidence,
                CASE WHEN _mgr IS NOT NULL THEN 'debt_carveout_regex_v1' ELSE NULL END AS manager_match_method
            FROM (
                SELECT
                    s.ack_id, s.raw_entity_name, s.raw_sponsor_name, s.plan_investment_amt,
                    {_alt_debt_carveout_subclass_sql()} AS asset_sub_class,
                    s.validation_status,
                    {_alt_debt_carveout_instrument_type_sql()} AS asset_type,
                    'MEDIUM' AS classification_confidence,
                    {_alt_debt_carveout_method_sql()} AS classification_method,
                    true AS manual_review_required,
                    current_timestamp AS routed_at,
                    'Alternatives' AS asset_class,
                    {debt_manager_case} AS _mgr
                FROM {glue_db}.{staging_table} s
                WHERE s.ack_id IN ({ids})
                  AND NOT {alt_skip_names}
                  AND NOT EXISTS (
                      SELECT 1 FROM phrase_matched_rows p
                      WHERE p.ack_id = s.ack_id AND p.raw_entity_name = s.raw_entity_name
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM override_matches o
                      WHERE o.ack_id = s.ack_id
                        AND o.raw_entity_name = s.raw_entity_name
                        AND o.raw_sponsor_name IS NOT DISTINCT FROM s.raw_sponsor_name
                        AND o.plan_investment_amt IS NOT DISTINCT FROM s.plan_investment_amt
                  )
            )
        ),
        debt_carveout_matched_rows AS (
            SELECT * FROM debt_carveout_matches WHERE asset_sub_class IS NOT NULL
        ),
        brand_matches AS (
            SELECT
                ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt,
                asset_sub_class, validation_status, asset_type,
                classification_confidence, classification_method,
                manual_review_required, routed_at, asset_class,
                _mgr AS matched_manager_name,
                CASE WHEN _mgr IS NOT NULL THEN 'HIGH' ELSE NULL END AS manager_match_confidence,
                CASE WHEN _mgr IS NOT NULL THEN 'brand_regex_v1' ELSE NULL END AS manager_match_method
            FROM (
                SELECT
                    s.ack_id, s.raw_entity_name, s.raw_sponsor_name, s.plan_investment_amt,
                    {_alt_brand_case_sql(2)} AS asset_sub_class,
                    s.validation_status,
                    {vehicle_case} AS asset_type,
                    'MEDIUM' AS classification_confidence,
                    {_alt_brand_method_case_sql()} AS classification_method,
                    true AS manual_review_required,
                    current_timestamp AS routed_at,
                    'Alternatives' AS asset_class,
                    s._mgr AS _mgr
                FROM entity_mgr_lookup s
                WHERE (lower(trim(s.asset_type)) IS NULL OR lower(trim(s.asset_type)) NOT IN ({brand_excluded}))
                  AND (
                      regexp_like(lower(s.raw_entity_name), '{ALT_BRAND_STRUCTURAL_MARKER_REGEX}')
                      OR lower(trim(s.asset_type)) IN ({trusted})
                  )
                  AND NOT regexp_like(lower(s.raw_entity_name), '{ALT_BRAND_NOISE_REGEX}')
                  AND NOT EXISTS (
                      SELECT 1 FROM phrase_matched_rows p
                      WHERE p.ack_id = s.ack_id AND p.raw_entity_name = s.raw_entity_name
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM debt_carveout_matched_rows d
                      WHERE d.ack_id = s.ack_id AND d.raw_entity_name = s.raw_entity_name
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM override_matches o
                      WHERE o.ack_id = s.ack_id
                        AND o.raw_entity_name = s.raw_entity_name
                        AND o.raw_sponsor_name IS NOT DISTINCT FROM s.raw_sponsor_name
                        AND o.plan_investment_amt IS NOT DISTINCT FROM s.plan_investment_amt
                  )
            )
        ),
        brand_matched_rows AS (
            SELECT * FROM brand_matches WHERE asset_sub_class IS NOT NULL
        ),
        sponsor_matches AS (
            SELECT
                ack_id, raw_entity_name, raw_sponsor_name, plan_investment_amt,
                asset_sub_class, validation_status, asset_type,
                classification_confidence, classification_method,
                manual_review_required, routed_at, asset_class,
                _mgr AS matched_manager_name,
                CASE WHEN _mgr IS NOT NULL THEN 'HIGH' ELSE NULL END AS manager_match_confidence,
                CASE WHEN _mgr IS NOT NULL THEN 'sponsor_brand_regex_v1' ELSE NULL END AS manager_match_method
            FROM (
                SELECT
                    s.ack_id, s.raw_entity_name, s.raw_sponsor_name, s.plan_investment_amt,
                    {_alt_brand_case_sql(2, "raw_sponsor_name")} AS asset_sub_class,
                    s.validation_status,
                    {vehicle_case_sponsor} AS asset_type,
                    'LOW' AS classification_confidence,
                    {_alt_brand_method_case_sql("raw_sponsor_name", "manual:sponsor_brand_match:")} AS classification_method,
                    true AS manual_review_required,
                    current_timestamp AS routed_at,
                    'Alternatives' AS asset_class,
                    v._mgr AS _mgr
                FROM {glue_db}.{staging_table} s
                LEFT JOIN sponsor_mgr_values v
                  ON lower(trim(s.raw_entity_name)) = v._ekey
                 AND coalesce(lower(trim(s.raw_sponsor_name)), '') = v._skey
                WHERE s.ack_id IN ({ids})
                  AND NOT {alt_skip_names}
                  AND s.raw_sponsor_name IS NOT NULL AND trim(s.raw_sponsor_name) <> ''
                  AND (lower(trim(s.asset_type)) IS NULL OR lower(trim(s.asset_type)) NOT IN ({brand_excluded}))
                  -- 2026-10-11: marker checked against sponsor+entity combined, not sponsor
                  -- alone -- issuer-group extractions (manager name in raw_sponsor_name,
                  -- generic "Fund XV, L.P." wrapper in raw_entity_name) were blocking
                  -- already-approved ALT_BRAND_PATTERNS brands from ever reaching this gate
                  -- (Western Conference of Teamsters Pension Plan verification; see
                  -- project_dcio_alternatives_router memory).
                  AND regexp_like(lower(s.raw_sponsor_name) || ' ' || lower(s.raw_entity_name), '{ALT_BRAND_STRUCTURAL_MARKER_REGEX}')
                  AND NOT regexp_like(lower(s.raw_sponsor_name), '{ALT_BRAND_NOISE_REGEX}')
                  AND NOT regexp_like(lower(s.raw_sponsor_name), '{ALT_SPONSOR_EXCLUDE_REGEX}')
                  AND lower(trim(regexp_replace(s.raw_sponsor_name, '[0-9\\s]+$', ''))) <> lower(trim(s.raw_entity_name))
                  AND NOT EXISTS (
                      SELECT 1 FROM phrase_matched_rows p
                      WHERE p.ack_id = s.ack_id AND p.raw_entity_name = s.raw_entity_name
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM debt_carveout_matched_rows d
                      WHERE d.ack_id = s.ack_id AND d.raw_entity_name = s.raw_entity_name
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM brand_matched_rows b
                      WHERE b.ack_id = s.ack_id AND b.raw_entity_name = s.raw_entity_name
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM override_matches o
                      WHERE o.ack_id = s.ack_id
                        AND o.raw_entity_name = s.raw_entity_name
                        AND o.raw_sponsor_name IS NOT DISTINCT FROM s.raw_sponsor_name
                        AND o.plan_investment_amt IS NOT DISTINCT FROM s.plan_investment_amt
                  )
            )
        ),
        sponsor_matched_rows AS (
            SELECT * FROM sponsor_matches WHERE asset_sub_class IS NOT NULL
        ),
        {asset_type_pass}
        ,
        re_fund_matched_rows AS (
            -- 6. real estate funds: see ALT_RE_FUND_REGEX
            SELECT
                s.ack_id, s.raw_entity_name, s.raw_sponsor_name, s.plan_investment_amt,
                'Real Estate' AS asset_sub_class,
                s.validation_status,
                {vehicle_case} AS asset_type,
                'MEDIUM' AS classification_confidence,
                're_fund:v1' AS classification_method,
                true AS manual_review_required,
                current_timestamp AS routed_at,
                'Alternatives' AS asset_class,
                s._mgr AS matched_manager_name,
                CASE WHEN s._mgr IS NOT NULL THEN 'HIGH' ELSE NULL END AS manager_match_confidence,
                CASE WHEN s._mgr IS NOT NULL THEN 'brand_regex_v1' ELSE NULL END AS manager_match_method
            FROM entity_mgr_lookup s
            WHERE regexp_like(lower(coalesce(s.asset_type, '')), '{ALT_RE_FUND_ASSET_TYPE_REGEX}')
              AND TRY_CAST(s.plan_investment_amt AS double) > 0
              AND {re_fund_cond}
              AND NOT EXISTS (
                  SELECT 1 FROM (
                      SELECT ack_id, raw_entity_name FROM override_matches
                      UNION ALL SELECT ack_id, raw_entity_name FROM phrase_matched_rows
                      UNION ALL SELECT ack_id, raw_entity_name FROM debt_carveout_matched_rows
                      UNION ALL SELECT ack_id, raw_entity_name FROM brand_matched_rows
                      UNION ALL SELECT ack_id, raw_entity_name FROM sponsor_matched_rows
                      UNION ALL SELECT ack_id, raw_entity_name FROM asset_type_matched_rows
                  ) p
                  WHERE p.ack_id = s.ack_id AND p.raw_entity_name = s.raw_entity_name
              )
              -- the same holding already in a vehicle table, by name or amount
              AND NOT EXISTS (
                  SELECT 1 FROM (
                      SELECT ack_id, raw_entity_name, plan_investment_amt FROM {glue_db}.plan_cit_history
                      WHERE ack_id IN ({ids})
                      UNION ALL
                      SELECT ack_id, raw_entity_name, plan_investment_amt FROM {glue_db}.plan_mf_history_v3
                      WHERE ack_id IN ({ids})
                  ) v
                  WHERE v.ack_id = s.ack_id
                    AND (v.raw_entity_name = s.raw_entity_name
                         OR round(CAST(v.plan_investment_amt AS double))
                            = round(CAST(s.plan_investment_amt AS double)))
              )
        ),
        all_rows AS (
            SELECT {_ALT_INSERT_COLUMNS} FROM override_matches
            UNION ALL
            SELECT {_ALT_INSERT_COLUMNS} FROM phrase_matched_rows
            UNION ALL
            SELECT {_ALT_INSERT_COLUMNS} FROM debt_carveout_matched_rows
            UNION ALL
            SELECT {_ALT_INSERT_COLUMNS} FROM brand_matched_rows
            UNION ALL
            SELECT {_ALT_INSERT_COLUMNS} FROM sponsor_matched_rows
            UNION ALL
            SELECT {_ALT_INSERT_COLUMNS} FROM asset_type_matched_rows
            UNION ALL
            SELECT {_ALT_INSERT_COLUMNS} FROM re_fund_matched_rows
        ),
        llm_lookup AS (
            -- Name-keyed Gemini answers (src/alt_manager_llm.py). Filling from the
            -- cache here keeps LLM-found managers across this DELETE+INSERT
            -- re-route; never overrides a manager a pass above already set.
            SELECT name_key, manager, match_confidence, method FROM (
                SELECT name_key, manager, match_confidence, method,
                       row_number() OVER (PARTITION BY name_key ORDER BY looked_up_at DESC) AS rn
                FROM {glue_db}.alt_manager_llm_lookup
                WHERE status = 'ACCEPTED' AND manager IS NOT NULL
            ) WHERE rn = 1
        )
        SELECT
            r.ack_id, r.raw_entity_name, r.raw_sponsor_name, r.plan_investment_amt,
            r.asset_sub_class, r.validation_status, r.asset_type, r.classification_confidence,
            r.classification_method, r.manual_review_required, r.routed_at, r.asset_class,
            coalesce(r.matched_manager_name, l.manager) AS matched_manager_name,
            CASE WHEN r.matched_manager_name IS NULL AND l.manager IS NOT NULL
                 THEN l.match_confidence ELSE r.manager_match_confidence END AS manager_match_confidence,
            CASE WHEN r.matched_manager_name IS NULL AND l.manager IS NOT NULL
                 THEN l.method ELSE r.manager_match_method END AS manager_match_method
        FROM all_rows r
        LEFT JOIN llm_lookup l ON l.name_key = lower(trim(r.raw_entity_name))
        -- never a holding (repo / total / receivable / cash lines): ALT_NON_HOLDING_REGEX
        WHERE NOT regexp_like(lower(coalesce(r.raw_entity_name, '')), '{ALT_NON_HOLDING_REGEX}')
        -- public / long-only fund lines (RE securities, RE index, share classes, models)
          AND NOT {_alt_public_fund_sql("r.raw_entity_name")}
        -- Runs after the guarded DELETE, so the only rows left for these acks are
        -- ones the router can't regenerate; never insert a second copy of them.
        -- Keyed on name AND sponsor: boilerplate labels ("Partnership/joint
        -- venture interests") repeat across distinct funds named only in
        -- raw_sponsor_name, so one kept row must not block its siblings.
        -- Also keyed on sponsor AND amount: a kept jv_rules R04 row carries the
        -- sponsor's fund name as raw_entity_name, so the label row ("Limited
        -- Partnership" / KAYNE ANDERSON ... LP) the sponsor pass would route is
        -- the same holding under a different name.
          AND NOT EXISTS (
            SELECT 1 FROM {glue_db}.{target_table} k
            WHERE k.ack_id IN ({ids}) AND k.ack_id = r.ack_id
              AND ((lower(trim(k.raw_entity_name)) = lower(trim(r.raw_entity_name))
                    AND lower(trim(k.raw_sponsor_name)) IS NOT DISTINCT FROM lower(trim(r.raw_sponsor_name)))
                   OR (coalesce(trim(r.raw_sponsor_name), '') <> ''
                       AND lower(trim(k.raw_sponsor_name)) = lower(trim(r.raw_sponsor_name))
                       AND k.plan_investment_amt = r.plan_investment_amt))
        )
    """
    insert_sql = f"INSERT INTO {glue_db}.{target_table} ({_ALT_INSERT_COLUMNS}) {combined_sql}"
    # A fixed chunk size can't bound the lookup VALUES size: alt-heavy acks
    # (hundreds of distinct holdings each) push 25 acks past Athena's 262144-char
    # query limit. Halve and retry before anything runs, so no chunk half-applies.
    # The lookup VALUES are the part that grows (2026-11-03): one master-trust
    # filing alone can carry thousands of matched holdings, which no split can
    # shrink, and every split level re-ran both lookups under the write lock.
    # So before splitting, move the oversized lookups into short-lived Glue
    # tables holding the exact same rows -- the JOINs read them identically.
    spilled = []
    if len(insert_sql) > _ALT_ROUTE_MAX_SQL_CHARS:
        insert_sql, spilled = _alt_route_spill_lookups(
            glue_db, insert_sql,
            [(entity_mgr_map, entity_mgr_values), (sponsor_mgr_map, sponsor_mgr_values)])
    try:
        if len(insert_sql) > _ALT_ROUTE_MAX_SQL_CHARS and len(ack_ids) > 1:
            mid = len(ack_ids) // 2
            logger.info("Alt route SQL %d chars for %d acks; splitting", len(insert_sql), len(ack_ids))
            _route_alternatives_chunk(glue_db, staging_table, target_table, ack_ids[:mid])
            _route_alternatives_chunk(glue_db, staging_table, target_table, ack_ids[mid:])
            return
        stmts = [
            _alt_route_delete_sql(glue_db, staging_table, target_table, ids),
            insert_sql,
            _alt_tiaa_subclass_update_sql(glue_db, target_table, ids),
        ]
        for sql in stmts:
            qid = wr.athena.start_query_execution(sql=sql, database=glue_db, workgroup=wg, s3_output=s3)
            wr.athena.wait_query(query_execution_id=qid)
    finally:
        for table, path in spilled:
            try:
                wr.catalog.delete_table_if_exists(database=glue_db, table=table)
                wr.s3.delete_objects(path)
            except Exception as exc:
                logger.warning("Could not drop alt lookup table %s.%s: %s", glue_db, table, exc)
    logger.info("Routed alternatives rows %s -> %s for %d acks", staging_table, target_table, len(ack_ids))


# ---------------------------------------------------------------------------
# Brand/manager-name matching -- fallback match strategy inside
# _route_alternatives_from_staging's brand_matches CTE, complementary to
# ALT_FUND_PATTERNS above. ALT_FUND_PATTERNS only matches a generic phrase
# ("private equity", "real estate") in raw_entity_name; it structurally
# cannot catch a row whose name is *only* a manager brand with no such
# phrase (e.g. "AEA Investors Fund VII LP", "Silver Lake Alpine II"). This
# list is the vocabulary of known alt-manager brands, built 2026-09-20 from
# the 5,623 already-classified plan_alternatives_history rows and verified
# against a 714-row candidate pool pulled from staging before this router
# existed (see project_dcio_alternatives_router memory for the methodology
# and false-positive/duplicate-position findings that shaped the filters
# below). Grows over time as new managers are confirmed, the same way
# ALT_FUND_PATTERNS grows.
# (brand term, asset_type, asset_class)
ALT_BRAND_PATTERNS: List[Tuple[str, str, str]] = [
    ("aea investors", "Private Equity Fund", "Private Equity"),
    ("alcentra", "Private Credit Fund", "Private Credit"),
    ("ares management", "Private Credit Fund", "Private Credit"),
    ("basalt", "Infrastructure Fund", "Infrastructure"),
    ("blue owl", "Private Credit Fund", "Private Credit"),
    ("clayton, dubilier & rice", "Private Equity Fund", "Private Equity"),
    ("clearlake capital", "Private Equity Fund", "Private Equity"),
    ("clover", "Private Equity Fund", "Private Equity"),
    ("corbin capital", "Hedge Fund", "Hedge Fund"),
    ("crescent capital", "Private Credit Fund", "Private Credit"),
    ("eagle point", "Private Credit Fund", "Private Credit"),
    ("enervest", "Infrastructure Fund", "Infrastructure"),
    ("frazier", "Private Equity Fund", "Private Equity"),
    ("gcm grosvenor", "Private Equity Fund", "Private Equity"),
    ("general atlantic", "Private Equity Fund", "Private Equity"),
    ("genstar capital", "Private Equity Fund", "Private Equity"),
    ("gi partners", "Infrastructure Fund", "Infrastructure"),
    ("goldpoint partners", "Private Credit Fund", "Private Credit"),
    ("gso", "Private Credit Fund", "Private Credit"),
    ("hamilton lane", "Private Equity Fund", "Private Equity"),
    ("hancock natural resource group", "Infrastructure Fund", "Infrastructure"),
    ("harbourvest partners", "Private Equity Fund", "Private Equity"),
    ("harrison street", "Real Estate Fund", "Real Estate"),
    ("harvest partners", "Private Equity Fund", "Private Equity"),
    ("insight partners", "Private Equity Fund", "Private Equity"),
    ("intercontinental", "Real Estate Fund", "Real Estate"),  # overridden below
    ("kayne anderson", "Infrastructure Fund", "Infrastructure"),
    # Added 2026-10-22: "orchard landmark" (Orchard Global Asset Management
    # fund) and "landmark infrastructure" (Landmark Infrastructure Partners,
    # a Landmark Dividend vehicle) MUST precede bare "landmark", which now
    # resolves to Ares Management (see ALT_MANAGER_OVERRIDES). Same asset
    # type/class as "landmark" so routing of these rows is unchanged -- only
    # matched_manager_name differs.
    ("orchard landmark", "Private Equity Fund", "Private Equity"),
    ("landmark infrastructure", "Private Equity Fund", "Private Equity"),
    ("landmark", "Private Equity Fund", "Private Equity"),
    ("mc credit", "Private Credit Fund", "Private Credit"),
    ("mcmorgan", "Real Estate Fund", "Real Estate"),
    ("mesirow", "Private Equity Fund", "Private Equity"),
    ("neuberger berman", "Private Equity Fund", "Private Equity"),
    ("nylcap", "Private Credit Fund", "Private Credit"),
    ("oaktree capital", "Private Credit Fund", "Private Credit"),
    ("onex", "Private Equity Fund", "Private Equity"),  # overridden below
    ("owl rock", "Private Credit Fund", "Private Credit"),
    ("pantheon", "Private Equity Fund", "Private Equity"),
    ("partners group", "Private Equity Fund", "Private Equity"),
    ("perella weinberg partners", "Private Equity Fund", "Private Equity"),
    ("pomona capital", "Private Equity Fund", "Private Equity"),
    ("rockpoint", "Real Estate Fund", "Real Estate"),
    ("segal marco", "Private Equity Fund", "Private Equity"),
    ("sentinel capital partners", "Private Equity Fund", "Private Equity"),
    ("siguler guff", "Private Equity Fund", "Private Equity"),
    ("silver lake", "Private Equity Fund", "Private Equity"),
    ("stonepeak", "Infrastructure Fund", "Infrastructure"),
    ("summit partners", "Private Equity Fund", "Private Equity"),
    ("tennenbaum", "Private Credit Fund", "Private Credit"),
    ("thoma bravo", "Private Equity Fund", "Private Equity"),
    ("trilantic capital partners", "Private Equity Fund", "Private Equity"),
    ("ullico", "Infrastructure Fund", "Infrastructure"),
    ("warburg pincus", "Private Equity Fund", "Private Equity"),
    ("white oak global advisors", "Private Credit Fund", "Private Credit"),
    ("whitehorse liquidity partners", "Private Credit Fund", "Private Credit"),
    ("windjammer capital", "Private Equity Fund", "Private Equity"),
    # Added 2026-09-24 from user's sourced 300-row candidate research (ADV/Form D/
    # 5500 filings) -- see project_dcio_alternatives_router memory. "ara"/"ipi" kept
    # scoped to multi-word phrases rather than bare terms: "ARA Core Property"
    # (American Realty Advisors) and "ARA Fund II LP" (Ara Partners) are two
    # unrelated managers that would otherwise collide on the same 3-letter substring.
    ("american core realty", "Real Estate Fund", "Real Estate"),
    ("ara core property", "Real Estate Fund", "Real Estate"),
    ("camden bonds plus", "Private Credit Fund", "Private Credit"),
    ("copperwood", "Private Equity Fund", "Private Equity"),
    ("crake", "Hedge Fund", "Hedge Fund"),
    ("davidson kempner", "Hedge Fund", "Hedge Fund"),
    ("falcon credit", "Private Credit Fund", "Private Credit"),
    ("farallon", "Hedge Fund", "Hedge Fund"),
    ("ipi data center", "Infrastructure Fund", "Infrastructure"),
    ("ironwood", "Private Credit Fund", "Private Credit"),
    ("madison core property", "Real Estate Fund", "Real Estate"),
    ("redwood opportunity", "Hedge Fund", "Hedge Fund"),
    ("saracen energy", "Private Equity Fund", "Private Equity"),
    ("spf securitized products", "Private Credit Fund", "Private Credit"),
    ("strategic portfolios", "Hedge Fund", "Hedge Fund"),
    ("weatherlow", "Hedge Fund", "Hedge Fund"),
    # Added 2026-09-24 (round 2) from the same sourced 300-row candidate
    # research -- 117 of 127 open_gap rows confirmed high-confidence
    # alternatives via independent web research (not just taxonomy text) on
    # every boundary case. Held back as data-insert-only, NOT added here:
    # "arrowstreet" (Alpha Extension is a 130/30-style equity extension, not
    # an alternative -- see plan_alternatives_history round-2 notes),
    # "crestline"/"viking global"/"cerberus" (each spans multiple asset_sub_
    # class categories across their own confirmed rows -- Cerberus alone hits
    # real estate, two different credit strategies, and PE -- so no single
    # fixed category is safe to force onto future rows).
    ("entrustpermal", "Hedge Fund", "Hedge Fund"),
    ("kirkoswald", "Hedge Fund", "Hedge Fund"),
    ("bridgewater", "Hedge Fund", "Hedge Fund"),  # overridden below
    ("horsley bridge", "Private Equity Fund", "Private Equity"),
    ("digitalbridge", "Infrastructure Fund", "Infrastructure"),
    ("towerbrook", "Private Equity Fund", "Private Equity"),
    ("pretium", "Real Estate Fund", "Real Estate"),
    ("balyasny", "Hedge Fund", "Hedge Fund"),
    ("primavera capital", "Private Equity Fund", "Private Equity"),
    # "washington capital reef" ordered ahead of the broader "washington
    # capital" term below -- CASE picks the first matching WHEN, and the REEF
    # product line is Real Estate while the manager's other product defaults
    # to Private Credit (confirmed via 2026-09-24 research; see
    # project_dcio_alternatives_router memory).
    ("washington capital reef", "Real Estate Fund", "Real Estate"),
    ("washington capital", "Private Credit Fund", "Private Credit"),
    ("grosvenor wilmore", "Hedge Fund", "Hedge Fund"),
    ("foxhaven", "Hedge Fund", "Hedge Fund"),
    ("whitebox", "Hedge Fund", "Hedge Fund"),
    ("systematica", "Hedge Fund", "Hedge Fund"),
    ("alphadyne", "Hedge Fund", "Hedge Fund"),
    ("brevan howard", "Hedge Fund", "Hedge Fund"),
    ("francisco partners", "Private Equity Fund", "Private Equity"),
    ("vitruvian", "Private Equity Fund", "Private Equity"),
    ("goldentree", "Private Credit Fund", "Private Credit"),
    ("encap", "Private Equity Fund", "Private Equity"),
    ("ta realty", "Real Estate Fund", "Real Estate"),
    ("boyd watterson", "Real Estate Fund", "Real Estate"),
    ("trident capital", "Private Equity Fund", "Private Equity"),
    ("waud capital", "Private Equity Fund", "Private Equity"),
    ("patriot financial", "Private Equity Fund", "Private Equity"),
    ("boyu capital", "Private Equity Fund", "Private Equity"),
    ("hellman", "Private Equity Fund", "Private Equity"),
    ("sycamore partners", "Private Equity Fund", "Private Equity"),
    ("gtcr", "Private Equity Fund", "Private Equity"),
    ("cendana", "Private Equity Fund", "Private Equity"),
    # Added 2026-09-24 (round 3) from sponsor-name research on 50 "unclear"
    # generic-entity-name groups (see project_dcio_alternatives_router memory).
    # Specific terms ordered ahead of any broader/colliding term below so the
    # first-match-wins CASE picks the more specific category first.
    ("golden tree", "Private Credit Fund", "Private Credit"),  # space variant of "goldentree"
    ("peak rock capital credit", "Private Credit Fund", "Private Credit"),  # ordered before "peak rock capital"
    ("peak rock capital", "Private Equity Fund", "Private Equity"),
    ("tcw direct lending", "Private Credit Fund", "Private Credit"),  # scoped narrow: TCW Group overall
    # is multi-strategy (confirmed via 2026-09-24 research), so no bare "tcw" term is added.
    # Added 2026-09-30: Brookfield and CBRE are both multi-strategy managers (infra/real
    # estate/PE/credit for Brookfield; private RE/infra/RE credit/listed real assets for
    # CBRE), so neither gets a bare brand-wide term -- see project_dcio_alternatives_router
    # memory for the reconciled dollar-bucket research behind each scoped term below.
    # No bare "brookfield" term: its own parent stock/bonds and public-listed affiliates
    # (Brookfield Infrastructure Partners/BIP, Brookfield Renewable, etc.) would collide.
    ("brookfield capital partners", "Private Equity Fund", "Private Equity"),
    ("brookfield cap ptnrs", "Private Equity Fund", "Private Equity"),
    ("brookfield special investments", "Private Equity Fund", "Private Equity"),  # Brookfield's own
    # annual report places this strategy under Private Equity.
    ("brookfield strategic re", "Real Estate Fund", "Real Estate"),
    ("brookfield infra fund", "Infrastructure Fund", "Infrastructure"),  # narrower than "brookfield
    # infra" alone, which would also match the publicly-listed Brookfield Infrastructure Partners/BIP.
    # No bare "cbre" term: CBRE Group Inc (NYSE: CBRE) public stock and CBRE Services Inc public
    # bonds dominate the raw data (~97% of observed CBRE-brand dollars) and would swamp a bare term.
    ("cbre us logistics partners", "Real Estate Fund", "Real Estate"),
    ("cbre gip", "Infrastructure Fund", "Infrastructure"),  # GIP = CBRE IM's Global Investment
    # Partners infrastructure feeder vehicles.
    ("cbre strategic ptr", "Real Estate Fund", "Real Estate"),  # Strategic Partners US Opportunity
    ("cbre strategic partners", "Real Estate Fund", "Real Estate"),  # fund series; both the observed
    # "Ptr" abbreviation and the spelled-out form are covered.
    # Added 2026-09-30: discovery-search shortlist of single-strategy PE managers
    # (see project_dcio_alternatives_router memory for the distinct-name/dollar
    # reconciliation behind each term). Coller is the one multi-strategy name in
    # this batch (credit vs. PE secondaries) -- "coller credit" is listed first
    # so the more specific credit term wins before the broader PE term below.
    ("adams street partnership", "Private Equity Fund", "Private Equity"),
    ("adams street co-investment", "Private Equity Fund", "Private Equity"),
    ("advent international", "Private Equity Fund", "Private Equity"),
    ("cinven", "Private Equity Fund", "Private Equity"),
    ("welsh carson", "Private Equity Fund", "Private Equity"),
    ("wcas", "Private Equity Fund", "Private Equity"),
    ("american securities partners", "Private Equity Fund", "Private Equity"),
    ("green equity investors", "Private Equity Fund", "Private Equity"),  # Leonard Green's fund brand
    ("coller credit", "Private Credit Fund", "Private Credit"),
    ("coller capital", "Private Equity Fund", "Private Equity"),  # secondaries feeder funds
    # Added 2026-10-11: Western Conference of Teamsters Pension Plan gap-closing
    # research (see project_dcio_alternatives_router memory). Each confirmed via
    # independent web research before being added, per this file's standing
    # convention; scoped/overridden below where a bare name would collide with
    # an unrelated public security or a different product line from the same
    # manager.
    ("audax mezzanine", "Private Credit Fund", "Private Credit"),  # ordered ahead of
    # bare "audax" below -- Audax's credit arm (now "Audax Private Debt", formerly
    # "Audax Mezzanine") is a distinct product line from its PE business.
    ("audax", "Private Equity Fund", "Private Equity"),
    ("apax partners", "Private Equity Fund", "Private Equity"),
    ("centerbridge capital partners", "Private Equity Fund", "Private Equity"),
    ("greenbriar equity", "Private Equity Fund", "Private Equity"),
    ("clayton dubilier rice", "Private Equity Fund", "Private Equity"),  # no-punctuation
    # variant of the existing "clayton, dubilier & rice" entry above -- same firm.
    ("freeman spogli", "Private Equity Fund", "Private Equity"),
    ("innovatus", "Private Credit Fund", "Private Credit"),  # life-sciences lending specialist
    ("white oak", "Private Credit Fund", "Private Credit"),  # overridden below -- bare form of
    # the existing "white oak global advisors" entry above, same firm.
    ("unigestion akina", "Private Equity Fund", "Private Equity"),  # scoped to Akina,
    # Unigestion's PE/fund-of-funds product line; bare "unigestion" not added
    # (scope elsewhere unconfirmed).
    ("forest investment advisors", "Infrastructure Fund", "Infrastructure"),  # FIA, confirmed
    # $5.2B timberland/natural-resources manager serving pension clients.
    ("eig energy", "Infrastructure Fund", "Infrastructure"),  # EIG Global Energy Partners,
    # confirmed energy/energy-infrastructure private investment firm.
    ("yucaipa american alliance", "Private Equity Fund", "Private Equity"),  # scoped to this
    # confirmed buyout fund series rather than bare "yucaipa".
    ("waterfall victoria", "Private Credit Fund", "Private Credit"),  # scoped narrow -- bare
    # "waterfall" is a dictionary word with real collision risk; Waterfall Asset
    # Management's structured/ABS credit strategy is the confirmed manager here.
    ("monarch capital partners", "Private Credit Fund", "Private Credit"),  # scoped to this
    # product name, not bare "monarch" -- Monarch Alternative Capital is explicitly
    # multi-strategy (distressed debt, structured credit, real estate, special situations).
    ("md sass", "Hedge Fund", "Hedge Fund"),  # Government Agency Portable Alpha strategy --
    # MBS/CMO + derivative-overlay absolute-return product, not a plain credit fund.
    ("lone star", "Private Equity Fund", "Private Equity"),  # some collision risk as a
    # generic name; relying on the structural-marker gate + noise regex + asset-type
    # exclusions elsewhere in this router rather than skipping the confirmed Lone Star
    # Fund VIII-XI rows.
    ("ta associates", "Private Credit Fund", "Private Credit"),  # overridden below -- TA's
    # flagship business is growth equity, so this is scoped to its debt-fund product
    # line only.
]

# Added 2026-10-22 (per user request, staging gap check): Apollo, Ares,
# Carlyle and AlpInvest fund rows that no phrase/asset_type pass catches
# (blank asset_type, or a filer's "common stock"/"bond" tag on an LP) never
# reached this table -- 95 rows / $1.13B were left in staging only. These
# were kept manager-only (ALT_MANAGER_ONLY_TERMS) so a bare name never forced
# an asset class guess; the narrower strategy terms below pick the class
# first (CASE order = list order), and the bare brand defaults to Private
# Equity. Every term carries ALT_PARENT_BRAND_ISSUER_REGEX as a term override
# so the parents' own listed securities (Ares Management Corp, Carlyle Group
# Inc, Apollo Commercial RE Finance), their CLO note tranches and BDC
# preferreds stay out. Appended last so every older, more specific brand
# keeps priority for matched_manager_name.
ALT_PARENT_BRAND_PATTERNS: List[Tuple[str, str, str]] = [
    ("ares real estate", "Real Estate Fund", "Real Estate"),
    ("ares us real estate", "Real Estate Fund", "Real Estate"),
    ("ares industrial", "Real Estate Fund", "Real Estate"),
    ("black creek industrial", "Real Estate Fund", "Real Estate"),
    ("carlyle property", "Real Estate Fund", "Real Estate"),
    ("carlyle realty", "Real Estate Fund", "Real Estate"),
    ("apollo natural resource", "Infrastructure Fund", "Infrastructure"),
    ("carlyle power", "Infrastructure Fund", "Infrastructure"),
    ("carlyle infrastructure", "Infrastructure Fund", "Infrastructure"),
    ("apollo total return", "Private Credit Fund", "Private Credit"),
    ("apollo accord", "Private Credit Fund", "Private Credit"),
    ("apollo debt", "Private Credit Fund", "Private Credit"),
    ("apollo diversified credit", "Private Credit Fund", "Private Credit"),
    ("apollo credit", "Private Credit Fund", "Private Credit"),
    ("apollo asset backed", "Private Credit Fund", "Private Credit"),
    ("apollo euro principal finance", "Private Credit Fund", "Private Credit"),
    ("apollo atlas", "Private Credit Fund", "Private Credit"),
    ("ares senior direct", "Private Credit Fund", "Private Credit"),
    ("ares sdl", "Private Credit Fund", "Private Credit"),
    ("ares private credit", "Private Credit Fund", "Private Credit"),
    ("ares pcs", "Private Credit Fund", "Private Credit"),
    ("ares pathfinder", "Private Credit Fund", "Private Credit"),
    ("ares global multi", "Private Credit Fund", "Private Credit"),
    ("ares multi", "Private Credit Fund", "Private Credit"),
    ("ares credit", "Private Credit Fund", "Private Credit"),
    ("ares strategic income", "Private Credit Fund", "Private Credit"),
    ("ares diversified credit", "Private Credit Fund", "Private Credit"),
    ("ares difersified credit", "Private Credit Fund", "Private Credit"),  # filer typo
    ("ares dynamic credit", "Private Credit Fund", "Private Credit"),
    ("carlyle credit", "Private Credit Fund", "Private Credit"),
    ("carlyle tactical", "Private Credit Fund", "Private Credit"),
    ("carlyle direct lending", "Private Credit Fund", "Private Credit"),
    ("carlyle energy mezzanine", "Private Credit Fund", "Private Credit"),
    ("apollo", "Private Equity Fund", "Private Equity"),
    ("ares", "Private Equity Fund", "Private Equity"),
    ("carlyle", "Private Equity Fund", "Private Equity"),
    ("alpinvest", "Private Equity Fund", "Private Equity"),
]
ALT_BRAND_PATTERNS += ALT_PARENT_BRAND_PATTERNS
ALT_PARENT_BRAND_TERMS = {t for t, _, _ in ALT_PARENT_BRAND_PATTERNS}
ALT_PARENT_BRAND_ISSUER_REGEX = (
    r"\bclo\b|144a|\bfltg\b|\bvar\s+rt\b|\bcl\s+a\b|"
    r"preferred\s+stock|group\s+inc|inc/the|management\s+(corp|lp|inc)|"
    r"global\s+(management|mgmt)|capital\s+corp|acquisition\s+corp|"
    r"commercial\s+real\s+estat|coml\s+real\s+estate|real\s+estate\s+fin|"
    r"secd\s+lending|\bnotes?\b|\bdue\b|finance\s+(co|llc)|\bfin\s+(co|llc|subsidiary)|"
    r"\bpar\b|fixed\s+income|corporate\s+(bonds?|debt)|management\s+holdings|"
    r"hospitals|future\s+mobility|\bccia\b|"
    r"\d{1,2}[\s-](jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*[\s-]\d{4}"
)

# Per-term extra restriction, ANDed onto that term's match only. Both entries
# were confirmed false-positive-prone during 2026-09-20 verification: bare
# "intercontinental" mostly matches Intercontinental Exchange Inc (ICE) stock/
# bonds and InterContinental Hotels; bare "onex" coincidentally substring-
# matches Euronext, StoneX, Socionext.
ALT_BRAND_TERM_OVERRIDES: Dict[str, str] = {
    "intercontinental": "regexp_like(lower(raw_entity_name), 'reif|real estate')",
    "onex": "strpos(lower(raw_entity_name), 'onex partners') > 0",
    # Bridgewater's All Weather product is officially packaged today as a
    # multi-asset allocation strategy, not an alternative (confirmed via web
    # research 2026-09-24) -- 5 All Weather share classes were held back from
    # the round-2 promotion for this reason. This keeps the "bridgewater" term
    # valid for legitimate future matches (Pure Alpha etc.) while permanently
    # blocking any future All Weather row from auto-routing the same way.
    "bridgewater": "NOT regexp_like(lower(raw_entity_name), 'all weather')",
    # New 2026-10-07 bare "cbre" ALT_MANAGER_ONLY_TERMS entry (see
    # ALT_MANAGER_OVERRIDES) -- excludes "CBRE Group Real estate investment
    # trust" rows, which look like direct holdings of publicly-traded CBRE
    # Group Inc (NYSE: CBRE) stock rather than a CBRE-managed fund.
    "cbre": "NOT regexp_like(lower(raw_entity_name), 'cbre\\s+group')",
    # "Neuberger Berman" retail mutual fund / CIT share classes (Real Estate
    # R6, Mid Cap Growth, Genesis, Large Cap Value, Strategic MultiSector
    # Fixed Income Trust, etc.) legitimately contain "Fund"/"Trust" so they
    # pass the structural-marker gate, and get mistagged with alt-sounding
    # asset_type values (real estate, separate account, GIC) by the source
    # filer, so ALT_EXCLUDED_ASSET_TYPES never catches them either. Requiring
    # a genuine alt-fund keyword instead of a blocklist keeps this correct as
    # new retail products appear. Confirmed via 2026-09-25 row-level
    # verification: 101 rows/$372.3M -> 21 rows/$176.5M, zero genuine
    # Crossroads/Secondary Opportunities/Private Debt/CLO rows lost.
    # "putwrite" added same day: "NB US Equity Index Putwrite Fund LLC"
    # (asset_type "Private Fund - LLC") is a genuine private fund that
    # matched none of the other keywords and would otherwise silently drop
    # out of routing on any future filing of the same fund under a new
    # ack_id (2026-09-25 row-level verification).
    "neuberger berman": r"regexp_like(lower(raw_entity_name), 'crossroads|secondary\s+opp|private\s+debt|\bclo\b|loan\s+advisers|putwrite')",
    # "ullico" and "white oak global advisors" both false-positived on rows
    # like "PORTFOLIO 14 ULLICO INVESTMENT ADVISORS AB0662242 Dreyfus
    # Government Cash Management Short Term Investment Fund" -- a portfolio/
    # account header naming the manager gets concatenated onto a generic
    # Dreyfus cash-sweep MMF line item during extraction, and the brand term
    # matches the header even though the actual instrument is not a fund of
    # that manager's. Found + 6 rows manually deleted from
    # plan_alternatives_history 2026-09-25; this closes the underlying match
    # so it can't recur on a future filing of the same or a similar sweep
    # vehicle. Scoped to the confirmed generic-MMF signature (mirrors the
    # neuberger berman entry above) rather than a blanket rule, since other
    # brand terms haven't been confirmed to hit this same failure mode yet.
    # "class a stock" branch added 2026-09-26 after a full-universe dry run
    # of every ALT_BRAND_PATTERNS term found "Private Equity Fund: Ullico
    # Class A Stock" ($2,199,329) -- the "Private Equity Fund:" label
    # prefixed onto a bare stock-holding line supplies the "Fund" structural
    # marker, same concatenation failure mode, different shape.
    "ullico": r"NOT regexp_like(lower(raw_entity_name), 'dreyfus|government cash management|short term investment fund|class\s+a.*stock')",
    "white oak global advisors": r"NOT regexp_like(lower(raw_entity_name), 'dreyfus|government cash management|short term investment fund')",
    # "Ares Management" false-positived the same way as Ullico/White Oak
    # above, but on the manager's OWN parent-company stock/bond rows rather
    # than a cash sweep: e.g. "Ares Management Corp Cl A" or "Ares
    # Management LP Common Stock" have no fund vehicle at all, yet the bare
    # brand name plus a trailing "Corp"/"LP"/"Inc" satisfies the structural
    # marker gate. This had previously been patched 4 times as one-off
    # (ack_id, raw_entity_name) exclusions -- "ares management corp cl a"
    # (ack_id 20250813090708NAL0008939265001), "ares management lp common
    # stock" (20251009140213NAL0003632563001), "ares management lp"
    # (20251008131116NAL0009463904001), and "ares management corp"
    # (20251010151350NAL0008379297001) -- which only ever protected those
    # exact filings. This entry generalizes that to a term-level guard so it
    # also covers future filings under new ack_ids. Validated 2026-09-26
    # against the full plan_holdings_staging universe of "ares management"
    # rows: catches all 4 rows above plus a new gap row ("Ares Management LP
    # Common Stock", $2,825,399, ack_id 20251009140213NAL0003632563001)
    # found by the same dry run, while leaving both confirmed-legitimate
    # Ares fund names (Landmark Real Estate Partners VII LP, Senior Direct
    # Lending Fund Cayman III LP) and 2 genuinely ambiguous rows ("Ares
    # Management ARES EUROPEAN REAL ESTATE", "Ares Management NA")
    # untouched. The old per-ack_id exclusion list was removed 2026-09-26
    # as redundant with this term-level guard.
    "ares management": r"NOT regexp_like(lower(raw_entity_name), '^ares management(\s+(corp|lp|inc))?\.?(\s+(common\s+stock|cl\.?\s*a))?\.?$')",
    # "Perella Weinberg Partners" (PWP) is a publicly-traded parent company
    # (formed via de-SPAC, hence its own literal "Class A common stock")
    # whose legal name happens to contain "partners", satisfying the
    # structural marker gate on its own stock -- no fund vehicle involved.
    # An initial narrow fix (block bare name + "common/preferred stock" only)
    # missed a wide tail of the same underlying holding recorded with
    # inconsistent suffixes across filings/extractions: bare "Perella
    # Weinberg Partners", "...CL A", "...Equity", and numeric/CUSIP-prefixed
    # variants ("71367G102 Perella Weinberg Partners", "Perella Weinberg
    # Partners 7801/3563/4500/6310", "5882 Perella Weinberg Partners Class
    # A"), none tagged with a trusted asset_type. Switched 2026-09-26 to an
    # allowlist requiring "fund" appear in the name instead, which is what
    # every genuine PWP-managed vehicle in the data has ("...ABV OPPTY
    # FUNDII/FUNDIII", "Other Private Equity Fund PERELLA WEINBERG PARTNERS
    # ABV OPPTY OFFSHORE FD II B") and none of the bare-stock rows do.
    # Mirrors the neuberger berman allowlist entry above for the same reason
    # (brand term collides with the parent company's own plain-English name).
    "perella weinberg partners": r"regexp_like(lower(raw_entity_name), 'fund')",
    # "Partners Group Holding AG" (and its ticker-free/abbreviated forms
    # "Partners Group Holding" and "Partners Group HLG") is the
    # publicly-traded parent; same shape as PWP above -- "partners" in its
    # legal name satisfies the structural marker gate on its own
    # stock/equity/bond, no fund vehicle involved. Broadened 2026-09-26
    # (full-universe dry run, then a second pass over that same dry run's own
    # "still matching" output) beyond the originally-found "...Common Stock
    # CHF.01"/"...Publiclytraded stock" rows (~$8.2M) after finding: the bare
    # parent name untagged ("PARTNERS GROUP HOLDING AG" alone, asset_type
    # "common stock"); "...Equity"/a "bond" line for "PARTNERS GROUP HOLDING"
    # (no "AG"); and "PARTNERS GROUP HLG CHF0.01 (REGD)" (same CHF-par-value
    # signature as the Holding AG rows, "HLG" abbreviating "Holding"). Also
    # blocks two unrelated companies that substring-match "partners group"
    # but aren't the Partners Group PE firm at all: "FleetPartners Group
    # Ltd" (asset_type "corporate stock - common") and "Financial Partners
    # Group Co Ltd" (seen twice, tagged "NPV" and "Publiclytraded stock" --
    # both public-stock signatures, no fund characteristics anywhere in the
    # data). None of the genuine Partners Group fund products (Private
    # Equity Master Fund, Private Credit Strategy, Real Estate Secondary,
    # Client Access, Global Infrastructure, Kingdom LP, etc.) contain
    # "holding"/"hlg"/"fleetpartners"/"financial partners group", so this is
    # safe to key on rather than the narrower "...stock"-suffix-only shape.
    "partners group": r"NOT regexp_like(lower(raw_entity_name), '^(\S+\s+)?partners group (holding|hlg)\b|fleetpartners group|financial partners group')",
    # Added 2026-10-11 (Western Conference of Teamsters gap-closing, Fix B).
    # TA Associates' flagship business is growth equity, not credit -- scoping
    # the bare "ta associates" brand term to its confirmed debt-fund product
    # line only (Western's rows are "Debt Fund"/"Subordinated Debt Fund")
    # avoids mis-tagging any future growth-equity TA Associates row as credit.
    "ta associates": r"regexp_like(lower(raw_entity_name), 'debt')",
    # Reuses the same Dreyfus/cash-sweep guard already applied to "white oak
    # global advisors" above, now that bare "white oak" is also a brand term.
    "white oak": r"NOT regexp_like(lower(raw_entity_name), 'dreyfus|government cash management|short term investment fund')",
}
# 2026-10-22: see ALT_PARENT_BRAND_PATTERNS.
ALT_BRAND_TERM_OVERRIDES.update({
    t: f"NOT regexp_like(lower(raw_entity_name), '{ALT_PARENT_BRAND_ISSUER_REGEX}')"
    for t, _, _ in ALT_PARENT_BRAND_PATTERNS
})

# Terms that need a word-boundary match rather than plain substring -- "gso"
# is a substring of unrelated names ("Kingsoft", "GSODLN" swap tickers,
# "GSOF"-named LLCs unrelated to GSO Capital Partners). Found via the
# 2026-09-21 backfill verification (3 confirmed false positives: a HK-listed
# stock and an interest rate swap had been routed in as GSO Capital Partners
# private credit); fixed here so it can't recur on newly processed PDFs.
ALT_BRAND_WORD_BOUNDARY_TERMS = {
    "gso",
    # Added 2026-10-11 (Western gap-closing, Fix B): "ares" bare-substring
    # matched "...SHARES" the same way documented for
    # ALT_MANAGER_ONLY_WORD_BOUNDARY_TERMS below; "kps" is a 3-char term with
    # the same collision risk, boundary-matched defensively.
    "ares",
    "kps",
} | {t for t, _, _ in ALT_PARENT_BRAND_PATTERNS if t.startswith("ares ")}

# Same word-boundary protection, extended 2026-10-06 for ALT_MANAGER_ONLY_TERMS
# bare terms short/common enough to collide mid-word: bare "ares" plain-substring
# matched "Vanguard Real Estate Index Fund Admiral SHARES" (29 rows, ~$14M) in
# verification -- "shares" contains "ares" with no word boundary around it under
# plain strpos. "ifm" and "aqr" are defensively boundary-matched too since
# they're 3-char bare terms, even though no live collision was found for them.
ALT_MANAGER_ONLY_WORD_BOUNDARY_TERMS = {"ares", "ifm", "aqr", "kkr", "dfa", "hcp"} | {
    # Added 2026-10-07 from the facets_full_values.txt 551-rule candidate
    # audit (manager-matching rules for matched_manager_name IS NULL rows).
    # Every term below was verified against live plan_alternatives_history
    # data before being added; word-boundary matching is applied broadly to
    # all of them (not just a hand-picked short-term subset) so the SQL
    # implementation faithfully mirrors the source file's own
    # '(?:^| )TERM(?= |$)'-anchored regex design and never drifts looser
    # than what was actually verified.
    "asb", "allegiance real estate", "vanguard", "dws", "prin real estate", "spdr",
    "t rowe price", "t iaa", "teachers insurance", "cref real estate",
    "college retirement equities", "tcp direct lending", "vpc asset",
    "credit suisse real estate", "bpea strategic healthcare", "ifmglobalinfrastructureuslp",
    "mfs global real estate", "mfs vitt", "duff phlp", "duff phil", "centersquare",
    "centersquarreal", "centersquared", "ironsides", "private equity core fund",
    "private advisors", "private adv small co", "pa small company private equity",
    "peg global private", "iif erisa", "us real estate investment fund",
    "u s real estate investment fund", "us real estate invt fund",
    "us real estate invest fund", "baron", "john hancock real estate", "jh real estate",
    "jhlic usa", "hancock us real estate", "john hancock variable insurance",
    "john hancock funds ii real estate", "john hancock usa real estate",
    "john hancock infrastructure", "john hancockinfrastructure", "tenzing",
    "allegience real estate", "mesa west", "iron point", "kps special", "kps", "hig", "h i g",
    "dune real estate", "heitman", "angelo gordon", "alinda", "westbrook real estate",
    "westport capital", "walton street", "walton st", "sequoia capital", "sequoia cap",
    "sequoia us", "sequoia use", "sequoia global", "schroder", "schroders", "sculptor",
    "sculptore", "sculpter", "tiger infrastructure", "stoltz", "rmwc",
    "orion european real estate", "mason wells", "icg", "first eagle direct lending",
    "fort washington", "gtis", "corten real estate", "capital international private equity",
    "capital intl private equity", "centerbridge", "cerberus", "cerebrus", "advent intl",
    "advent latin american", "andreessen horowitz", "aew", "angel oak", "artemis real estate",
    "wheelock street", "waterland private equity", "waterland private equityfund", "wp global",
    "vortus", "unicorn partners", "zouk", "us venture partners", "white oak", "windjammer",
    "xenon private equity", "yorktown energy", "urban american real estate", "valinor cap",
    "waterfall victoria", "unigestion", "union capital", "turn river",
    "turnbridge real estate", "verdane", "weathergage", "veritas capital", "versant venture",
    "versus capital", "tpg real estate partners", "venrock", "arena short duration",
    "two sigma", "volition capital", "volition vpension", "wynnchurch", "yucaipa",
    "sterling group partners", "tailwater", "strategic value ss", "sdc diof",
    "think investment", "think investments", "think invt", "seer cre", "sei private",
    "sei gpa", "sei cit", "scout energy", "seidler equity", "sandbrook", "sango capital",
    "sango pe", "tiff private equity", "senator global", "sentinel real estate",
    "ta associates", "silver creek", "silver creekspecial", "silver hill", "silver oak",
    "silverpeak", "tiger pacific", "singerman real estate", "town lane real estate",
    "sk capital", "skybridge", "slate canada", "slate canadian", "sona credit", "soroban",
    "southern cross latin america", "varde", "ti platform", "teng yue", "scale ventures",
    "torchlight debt", "stellus private credit", "stepstone", "rialto real estate",
    "accomplice fortuity", "adams street", "rockland power", "proa buyout",
    "riverrock european", "rockwood capital", "3i europartner", "prospect venture",
    "regents gate", "quantum energy", "quantum parallel", "ridgewood energy",
    "riverside strategic capital", "raith real estate", "raven rpm", "rcp direct", "rcp fund",
    "rcp xii", "rcp xiii", "rcp xiv", "rcp xv", "rcp xvi", "sun mountain private credit",
    "related real estate", "renaissance venture capital", "ridgemount equity",
    "bridge workforce", "riverstone global energy", "cross ocean", "boundary creek",
    "inflexion", "patria infrastructure", "patria private equity", "patria brazilian",
    "patriabrazilian", "portfolio advisors", "palatine real estate", "matrix capital",
    "monarch capital partners", "moorfield", "mountgrange", "msd real estate",
    "multiples private equity", "park st cap", "pemberton strategic", "permal private equity",
    "pinebridge", "locust point", "nch agribusiness", "new mountain private credit",
    "park presidio", "novaquest", "northwood real estate", "penn square global",
    "oakley capital", "pitango venture", "primavera spring", "ocp asia", "onyxpoint",
    "opera smallcap", "libremax", "lubertadler", "icon infrastructure", "idg china venture",
    "imm rosegold", "indaba capital", "innovatus", "insight venture", "kinterra", "instaragf",
    "highvista", "junto offshore", "jadian real estate", "hosen private equity", "hines",
    "hirtle callaghan", "lindsell train", "lombard odier", "jlc infrastructure", "jmi equity",
    "luxor capital", "m esirow", "m onroe capital", "madison international real estate",
    "mainsail", "madison realty", "entrust cap", "entrust capital", "eqt infrastructure",
    "grain infrastructure", "greenbriar equity", "grosvenor infrastructure",
    "grosvenor institutional", "grosvenor real estate", "gcmgrosvenor", "gcm strat invest",
    "grosvenor private credit", "harbert", "ember infrastructure", "capman nordic",
    "fengate infrastructure", "golub capital", "fir tree real estate", "firebolt ventures",
    "five points small buyout", "hbk", "fortress credit", "fortress lending",
    "fortress real estate opportunities", "foundry venture", "francisco beyondtrust",
    "freeman spogli", "eig energy", "graham absolute return", "great hill equity",
    "garda fixed income", "one river", "harrison st project", "hidden harbor", "gauge capital",
    "anacap", "cim infrastructure", "bdcm offshore", "broad peak", "blue torch",
    "darwin private equity", "alcion real estate", "consonance private equity",
    "panco strategic", "camber capital", "dsf multi family", "dsf multifamily",
    "berkeley partners", "capitala private credit", "capitalworks private equity",
    "clearlake opportunities", "climate adaptive infrastructure", "carmel partners",
    "castlelake", "coller secondaries", "commonfund", "contrarian distressed", "crestline",
    "cat rock", "cyrus opportunities", "blackchamber", "charles river partners",
    "chicago pacific founders", "dunedin buyout", "alpstone", "400 capital",
    "36 south kohinoor", "apax partners", "776 fund", "776 arete", "abbott capital",
    "angeles private credit", "abs direct equity", "abs opp", "abs directional",
    "aetos capital", "aua private equity", "asia alternatives", "bain capital",
    "balance point", "balance legal", "agellus", "agilitas", "axium", "bailard",
    "viking global", "american realty", "vgslx", "1vgslx", "massachusetts financial services",
    "duff phelps", "vrts dp", "janus henderson", "dw s r real estate", "deutsche real estate",
    "deutsche funds deutsche real estate", "deutsche bank real estate", "ishares",
    "blrk global", "blrk", "blackrck", "br real estate", "princial real estate",
    "pri real estate", "pgi us real estate", "pgi cit us real estate", "df a",
    "northern global", "northern gbl", "northern glob", "northern trust investments",
    "nt collective global", "mfc flexshares", "flexshares", "state street",
    "real estate select sctr spdr", "russell global", "schwab fundamental", "third avenue",
    "1tarzx", "amcen", "amercent", "amer cent", "columbia real estate", "columbia creyx",
    "coheen steers", "davis real estate", "fid real estate", "franklin real estate",
    "franklin templeton", "lazard", "global x", "wellington real estate", "westwood",
    "pacer benchmark", "bny mellon developed", "mellon eb us real estate",
    "bank of new york mellon eb us", "impax global", "clarion real estate", "clarion global",
    "clarion glbl", "clarion partners", "lion industrial", "alliancebern",
    "ab global real estate", "delaware real estate", "delaware vip real estate",
    "neurberer berman", "nueberger ber", "meeder miller", "manning napier", "aon", "mercer",
    "merer erisa", "willis towers watson", "towers watson", "wacap", "wa cap",
    "washington cap", "gateway real estate", "isq global infrastructure", "north haven",
    "breit", "goldman sachs", "jp morgan", "jpmorgan", "jp m organ", "jpm", "jpg peg", "jpmcb",
    "dra growth", "antin infrastructure", "barings core property", "greystar real estate",
    "stockbridge", "townsend real estate", "north bridge venture", "north bridge vntre",
    "rho ventures", "transpose platform", "sun capital partners", "brookwood real estate",
    "graycliff", "m d sass", "highbridge", "lcn core income", "lexington cap",
    "lexington private equity", "glenmede private equity", "crow holdings",
    "bluerock total income", "altantic creek", "panda power generation",
    "normandy real estate", "infrared active real estate", "europa secondary", "first sentier",
    "elliot int", "ubs trumbull", "ubs archmore", "churchill middle market",
    "churchhill middle market", "glouston", "ag direct lending", "wcp real estate",
    "wcp special core", "global infrastructure ptnrs", "global infrastructure prt", "valic",
    "variable annuity life insurance", "corebridge", "empower real estate",
    "greatwest real estate", "mywayretirement", "mywayret", "mywayrtmt", "myway retirement",
    "voya private credit", "voya senior loan", "sentry life insurance",
    "virtus global real estate", "virtus opportunities trust real estate",
    "nvesco real estate", "sigular guff", "star america infrastructure", "whi real estate",
    "ara fund ii"
} | {
    # added 2026-10-07 from facets_full_values_2.txt manager-matching update
    # (80 rules reviewed: 78 agreed [17 revised + 61 added] implemented here,
    # 2 disagreed [R449 bare "bpif" -- superseded by more precise bpif
    # nontaxable/non taxable entries below; R600 bare "perella weinberg" --
    # would reopen the de-SPAC'd-stock false positive the "fund"-qualified
    # ALT_BRAND_TERM_OVERRIDES entry already guards against] -- each
    # independently re-verified against live plan_alternatives_history
    # matched_manager_name IS NULL rows before inclusion).
    "sjc onshore direct lending", "dover street", "prime property fund", "klcp",
    "tci real estate", "strategic partners offshore real estate", "bcp infrastructure",
    "blue own digital infrastructure", "berkshire fund", "metropolitan real estate",
    "sweetwater private equity", "trident viii", "pramerica real estate",
    "prisa real estate", "duration transportation infrastructure", "wng aircraft",
    "gi data infrastructure", "asf vii", "1788 paumanok fund a", "k3 private investors",
    "ac carbon cayman", "ae real estate partnership", "blg turkish real estate",
    "italian real estate special situations ii", "wilton private equity fund",
    "pgi global real estate", "drc european real estate", "drc euro real estate",
    "select manager fund iii", "aacp japan buyout", "hsi real estate", "hsrep vi",
    "oak street real estate", "crown global secondaries", "benson elliot real estate",
    "bhdg systematic", "bsof parallel offshore", "bluemountain montenvers",
    "bpif nontaxable", "bpif non taxable", "amp capital global infrastructure",
    "tpg real estate ptns", "park street capital", "fid intl real estate",
    "first t rust senior loan", "vangaurd real estate", "real estate index fund admiral",
    "real estate index admiral", "real estate idx admiral", "real estate index admr",
    "real estate idx adm", "real estate admiral", "american strategic value realty",
    "graduate hotels real estate", "pw real estate fund iii",
    "high street real estate fund vi", "ara europe active real estate",
    "gaticule managed fund", "oakhurst real estate fund", "abpci direct lending",
    "bluebay direct lending", "baring india private equity", "dlj real estate",
    "geam international private equity", "mellon venture capital",
    "radcliffe spac opportunities", "radcliffe private equity", "icapital infrastructure",
    "guidestone global real estate", "parametric defensive equity",
    "northern trust government short term", "nvit real estate",
    "nationwide nvit real estate", "ecofin global reninfrastructure", "recurrent mlp",
    "centre globalinfrastructure", "catalyst mlp and infrastructure", "c&h steers",
} | {
    # added 2026-10-08 from facets_full_values_4.txt round 5 review.
    # Bare "mfs" plain-substring matched a live CUSIP-like identifier
    # ("SBMFSDJ2 PVTPL STACK INFRASTRUCTURE...") -- no word boundary exists
    # there since 'B' and 'M' are both word chars, so \bmfs\b is required.
    # "lgima" is the same short-bare-acronym risk class (mfs/ares/ifm/aqr
    # precedent), defensively boundary-matched though no live collision was
    # found. "w capital partners" is a real, live collision: "ShoreView
    # Capital Partners" contains the literal substring "w capital partners"
    # (the trailing "...vieW CAPITAL PARTNERS") -- \b fails to match there
    # since the preceding 'e' is a word char, but correctly matches the
    # standalone "W Capital Partners III LP" rows.
    "mfs", "lgima", "w capital partners",
}

# Sponsor-name fallback pass (added 2026-09-24, round 3): raw_sponsor_name
# carries the real manager/fund name for rows where raw_entity_name is a
# generic placeholder ("Partnership/joint venture interests", "N/A Limited
# Partnerships", "Limited Liability Company") -- confirmed against 786 rows
# across 50 such placeholder groups (see project_dcio_alternatives_router
# memory). Reuses ALT_BRAND_PATTERNS/_alt_manager_display_name against raw_sponsor_
# name instead, but a sponsor field just as often names a custodian bank or
# traditional (non-alternative) manager rather than an alt brand, so those
# must be excluded here even though they'd never appear in ALT_BRAND_PATTERNS
# in the first place -- this is a different failure mode (false "this row IS
# an alt, just under the wrong category" vs. false "this row is an alt at
# all"). List sourced from this round's manual candidate-extraction exclusion
# filter, verified against real data before promoting the 141-row round-3
# batch.
ALT_SPONSOR_EXCLUDE_REGEX = (
    r"dodge|pimco|blackrock|jp\s*morgan|fidelity|brandywine|"
    r"boston trust walden|bny mellon|amalgamated bank|dimensional fund advisors|"
    r"john hancock|franklin|putnam|invesco|lord abbett|american funds|"
    r"eaton vance|federated|brown brothers harriman|alliance bernstein|"
    r"tiaa|calvert|amana|aon hewitt|aon enhanced|guaranteed investment contract"
)


def _alt_brand_term_cond(term: str, column: str = "raw_entity_name", use_override: bool = True) -> str:
    """Shared condition-builder for one ALT_BRAND_PATTERNS term (consumed by
    _alt_manager_case_sql/_alt_manager_display_name): word-boundary regex for
    terms in ALT_BRAND_WORD_BOUNDARY_TERMS,
    plain substring otherwise, ANDed with ALT_BRAND_TERM_OVERRIDES when
    present. Centralizing this keeps asset_type/asset_class/classification_
    method/matched_manager_name from ever drifting out of sync on which rows
    a given brand term matches.

    `column` defaults to raw_entity_name (the original, higher-trust match
    target) but accepts raw_sponsor_name too, for the sponsor-name fallback
    pass added 2026-09-24 -- ALT_BRAND_TERM_OVERRIDES conditions themselves
    still reference raw_entity_name literally since every existing override
    was written/verified against that column; the sponsor-name pass doesn't
    use per-term overrides today, but this keeps the override behavior
    unchanged if it ever does."""
    term_sql = term.replace("'", "''")
    if term in ALT_BRAND_WORD_BOUNDARY_TERMS or term in ALT_MANAGER_ONLY_WORD_BOUNDARY_TERMS:
        cond = f"regexp_like(lower(trim({column})), '\\b{term_sql}\\b')"
    else:
        cond = f"strpos(lower(trim({column})), '{term_sql}') > 0"
    override = ALT_BRAND_TERM_OVERRIDES.get(term) if use_override else None
    if override:
        cond = f"({cond} AND {override})"
    return cond


def _alt_brand_when_lines(items, column: str = "raw_entity_name") -> list:
    """WHEN lines for (term, THEN-literal) pairs in ALT_BRAND_PATTERNS order.
    Added 2026-10-22: each contiguous run of ALT_PARENT_BRAND_TERMS becomes one
    WHEN carrying the ALT_PARENT_BRAND_ISSUER_REGEX guard once, with a nested
    CASE picking the first matching term. Same result as one guarded WHEN per
    term (the guard is identical for every term in the run), but inlining the
    ~600-char guard per term pushed the routing SQL from 155K to 254K chars --
    past _ALT_ROUTE_MAX_SQL_CHARS for even a single ack."""
    lines = []
    i = 0
    while i < len(items):
        term, val = items[i]
        if term not in ALT_PARENT_BRAND_TERMS:
            lines.append(f"        WHEN {_alt_brand_term_cond(term, column)} THEN {val}")
            i += 1
            continue
        j = i
        while j < len(items) and items[j][0] in ALT_PARENT_BRAND_TERMS:
            j += 1
        run = [(t, v, _alt_brand_term_cond(t, column, use_override=False)) for t, v in items[i:j]]
        any_cond = " OR ".join(c for _, _, c in run)
        inner = " ".join(f"WHEN {c} THEN {v}" for _, v, c in run)
        lines.append(
            f"        WHEN {ALT_BRAND_TERM_OVERRIDES[run[0][0]]} AND ({any_cond}) THEN CASE {inner} END"
        )
        i = j
    return lines


# A brand-name match only counts as an alternatives holding if the name also
# carries a private-fund structural marker, OR the staging asset_type is
# already one we trust for alts -- same two-sided gate validated against
# 5,623 ground-truth plan_alternatives_history rows. Without this, "Ares
# Management" would also match "Ares Management Corp Class A" (NYSE common
# stock) since the brand is a substring of the public company's own name too.
ALT_BRAND_STRUCTURAL_MARKER_REGEX = (
    r"\b(l\.?p\.?|llc|fund|partners?|trust|ltd|joint\s+venture|\bjv\b|"
    r"capital\s+partners|feeder|offshore|reif|limited\s+partnership)\b"
)
# "limited partnership" added 2026-09-30: the abbreviated "l.p."/"partners" forms above don't
# match a name that spells it out in full (e.g. "Blue Owl GP Stakes Pension Investors IV Limited
# Partnership" -- $2.75M confirmed missed for exactly this reason; see
# project_dcio_alternatives_router memory).
ALT_BRAND_TRUSTED_ASSET_TYPES = frozenset({
    "hedge fund", "joint venture", "real estate", "private equity funds",
    "103-12 investment entity", "partnership interest",
    "partnership/joint venture interest",
})

# Reject public-market instrument patterns even if a brand term and a
# structural marker both happen to match -- an independent safety net on top
# of the structural-marker gate above.
ALT_BRAND_NOISE_REGEX = (
    r"%|\bsr\.?\s+unsecured\b|\bcallable\s+notes?\b|\bdue\s+\d|"
    r"\bcorp\.?\s+debt\b|\bcorporate\s+(bond|debt)\b|\bcom\b|\badr\b|"
    r"\bcusip\b|\bsedol\b|\bnew\s+issue\b|\bcorporation\b\s*$|"
    # Added 2026-10-24: floating-rate CLO tranches ("ARES DIRECT LENDING 3A A2
    # 144A VAR RT") and the Apollo/Ares listed mortgage REITs (ARI, ACRE)
    # were routing via keyword:direct_lending / keyword:real_estate.
    r"\bares\b.*\bvar\s+rt\b|\b(apollo|ares)\s+(commercial|coml|cmmrl)\s+real\b"
)

# Additional asset_type exclusions beyond ALT_EXCLUDED_ASSET_TYPES |
# ALT_NOISE_ASSET_TYPES above -- public bond/equity instrument types that are
# more likely to slip through a bare brand-name match than a generic-phrase
# match, so they weren't needed on the keyword router but are here.
ALT_BRAND_EXTRA_EXCLUDED_ASSET_TYPES = frozenset({
    "corporate stock - common", "bond", "corp. debt instr. - all other",
    "equities", "corporate stock- preferred",
})


# ---------------------------------------------------------------------------
# Manager debt carve-out (added 2026-09-25). ALT_BRAND_PATTERNS can only map
# a brand term to ONE static (asset_type, asset_class) pair, so it can't
# express what row-level research proved true for these managers: the same
# brand name spans confirmed public debt (bonds/notes) and equity (common
# stock) holdings under one name, each needing different routing, and for
# Starwood specifically an unrelated same-prefix brand (Starwood Hotels &
# Resorts, now part of Marriott) has to be excluded explicitly. This pass
# runs before brand_matches so a specific per-manager debt/equity signal
# always wins over the generic brand bucket -- see _route_alternatives_
# from_staging's docstring for where it sits in the overall pass order.
#
# Built from row-level-verified ground truth, not from trusting asset_type or
# a regex blindly: Blue Owl's signals are copied from classify_blueowl.py
# (validated against a 247-row candidate pool over 6 iterations of fixes,
# used to route the manually-confirmed 123-row/$85.3M debt batch inserted
# 2026-09-25). Starwood's are newly derived from starwood_debt_confirmed.csv
# (89 rows) and cross-checked against known equity/private-fund/unrelated-
# brand examples from the same session's research. See scratchpad/
# validate_debt_carveout_patterns.py for the regression harness: 0
# mismatches against Blue Owl's full 247-row ground truth; 87/89 against
# Starwood's confirmed-debt set, with the 2 remaining rows (bare misspelled
# names, zero vocabulary or asset_type signal anywhere) correctly left
# unrouted for manual review rather than force-matched -- that's the
# deliberately conservative behavior, not a gap to close.
#
# Deliberately does NOT handle the private-fund case for either manager:
# Blue Owl's private-fund LP batch ($81.5M, 11 rows) is a separate, still-
# undecided item, and Starwood's one known private-fund row ("Starwood REIT
# CL I LP", $919) is left unrouted rather than guessing at a category for a
# single low-dollar row with no broader authorization. Both fall through to
# the existing brand_matches/sponsor_matches passes unchanged (Blue Owl
# already has a generic "blue owl" -> Private Credit Fund brand entry there;
# Starwood has none, so its one fund row simply stays unrouted, same as
# today).
ALT_MANAGER_DEBT_PATTERNS: Dict[str, Dict] = {
    "blue owl": dict(
        manager_name="Blue Owl Capital",
        exclude_regex=None,
        equity_regex=(
            r"\bcommon\s+stock\b|\bcorporate\s+stock\b|\bshares\b|\bcom\s+cl\s+a\b|"
            r"\bcl\s+a\b\s*$|\bclass\s+a\b|\bcom\s+ci\s+a\b|\bcorp\.?\s+ord\b|"
            r"\bord\b\s*$|\bequity\b|\bcom\b\s*$"
        ),
        debt_strong_regex=(
            r"\d+\.\d+%|\b144a\b|\bpvtpl\b|\bsr\.?\s*(nt|unsecured|notes?)\b|"
            r"\bsenior\s+unsecured\b|\bunsecured\s*global\s+notes?\b|"
            r"\bunsecured\s+notes?\b|\bnotes?\s+semi\s+annual\b|\bmatures?\b|"
            r"\bdue\b|\bdd\s+\d|\bcallable\b|\bfixed\s+income\b|"
            r"\bcorporate\s+(bond|debt)\b|\bbond\b|\bnt\b|\bser\b.*\bfltg\b|"
            r"\bfltg\s+rt\b|\bcompany\s+guar\b|\basset\s+leas\b|"
            r"\d\.\d{2}\s+\d{1,2}/\d{1,2}/\d{2,4}|\bnt\s+\d{3,4}\s+\d{3,4}\b|"
            r"\bn/?a\s+\d{2}/\d{2}/\d{4}\b"
        ),
        debt_weak_numeric_regex=r"^\d{4,}\s|\b\d{3,4}\s+\d{4,8}\b",
        debt_asset_types={
            "bond", "corporate bonds - other", "corp. debt instr. - preferred",
            "corp. debt instr. - all other", "corporate debt instruments",
        },
        instrument_type_rules=[
            (r"\basset\s+leas\b", "ABS"),
            (
                r"\bcompany\s+guar\b|\bsr\.?\s*(nt|unsecured|notes?)\b|"
                r"\bsenior\s+unsecured\b|\bsenior\b|144a|pvtpl|\bcallable\b",
                "Senior Notes",
            ),
        ],
        instrument_type_default="Corporate Bond",
    ),
    "starwood": dict(
        manager_name="Starwood Capital Group",
        exclude_regex=r"starwood\s+hotels",
        equity_regex=r"\bcom\b|\bcommon\s+stock\b|\bcorporate\s+stock\b\s*$",
        debt_strong_regex=(
            r"\d+\.\d+%|\b144a\b|\bpvtpl\b|\bsr\.?\s*(nt|unsecured|notes?)\b|"
            r"\bsenior\s+unsecured\b|\bdue\b|\bmatures?\b|\bcallable\b|"
            r"\bfltg\s+rt\b|\bcorporate\s+(bond|obligation|debt)\b|"
            r"\bcorp\.?\s+debt\b|\bbond\b|\bnt\b|\bmortgage\b|\bmtg\b|"
            r"\bcommercial\s+mortgage\b"
        ),
        debt_weak_numeric_regex=r"^\d{4,}\s|\b\d{3,4}\s+\d{4,8}\b",
        debt_asset_types={
            "bond", "corporate bonds - other", "corp. debt instr. - preferred",
            "corp. debt instr. - all other", "corporate debt instruments",
        },
        instrument_type_rules=[
            (r"commercial\s+mortgage|retail\s+ppty|retail\s+property", "CMBS"),
            (r"mortgage\s+residential|mortgage\s+re\b", "RMBS"),
            (r"\bsr\.?\s*(nt|unsecured|notes?)\b|\bsenior\b|144a|pvtpl", "Senior Notes"),
        ],
        instrument_type_default="Corporate Bond",
    ),
}


def _alt_debt_carveout_qualifies_sql(term: str, spec: Dict) -> str:
    """Boolean SQL expression: does this staging row (aliased `s`) belong to
    `term`'s manager debt carve-out? Gated on the manager name appearing in
    raw_entity_name, not an excluded unrelated same-prefix brand, not a row
    whose asset_type belongs to a different router entirely (mutual fund /
    CIT / commingled fund -- ALT_EXCLUDED_ASSET_TYPES) or a known bare
    public-security type (ALT_NOISE_ASSET_TYPES), not an equity-signal name,
    and carrying at least one debt signal -- a trusted asset_type, the
    strong vocabulary in the name/sponsor/asset_type (the last one catches
    data-quality artifacts like a coupon "4.750%" landing in the asset_type
    column instead of a real type tag, found verifying Starwood's ground
    truth), or -- name only, since sponsor free text carries unrelated
    reference numbers -- the weaker bare-digit-pair pattern.

    The asset_type exclusion was added after the generalized-survey pass
    (2026-09-25) found it missing here: unlike the brand-match pass, this
    gate had no guard against ordinary retail bond mutual funds/CITs whose
    name happens to contain both a manager brand term and the bare word
    "bond" (e.g. "Neuberger Berman Core Bond Fund"). The already-shipped
    Blue Owl/Starwood carveout rows happened to come out clean -- their
    debt_strong_regex vocabulary (144A, coupon %, "sr unsecured", etc.)
    didn't collide with retail fund names in practice -- but the gap was
    real and would have misfired on a manager with a blunter regex."""
    term_sql = term.replace("'", "''")
    gate = f"strpos(lower(trim(s.raw_entity_name)), '{term_sql}') > 0"
    if spec.get("exclude_regex"):
        gate += f" AND NOT regexp_like(lower(s.raw_entity_name), '{spec['exclude_regex']}')"
    non_alt_types = ", ".join(
        "'" + t.replace("'", "''") + "'" for t in sorted(ALT_EXCLUDED_ASSET_TYPES | ALT_NOISE_ASSET_TYPES)
    )
    not_other_router = f"lower(trim(s.asset_type)) NOT IN ({non_alt_types})"
    equity = f"regexp_like(lower(s.raw_entity_name), '{spec['equity_regex']}')"
    debt_types = ", ".join("'" + t + "'" for t in sorted(spec["debt_asset_types"]))
    is_debt = (
        f"(lower(trim(s.asset_type)) IN ({debt_types})"
        f" OR regexp_like(lower(s.raw_entity_name), '{spec['debt_strong_regex']}')"
        f" OR regexp_like(lower(s.raw_sponsor_name), '{spec['debt_strong_regex']}')"
        f" OR regexp_like(lower(s.asset_type), '{spec['debt_strong_regex']}')"
        f" OR regexp_like(lower(s.raw_entity_name), '{spec['debt_weak_numeric_regex']}'))"
    )
    return f"({gate} AND {not_other_router} AND NOT {equity} AND {is_debt})"


def _alt_debt_carveout_subclass_sql() -> str:
    """asset_sub_class CASE: 'Manager Debt Exposure' for any row qualifying
    under any manager in ALT_MANAGER_DEBT_PATTERNS, else NULL (filtered out
    by the wrapping *_matched_rows CTE, same pattern as brand_matches)."""
    lines = ["CASE"]
    for term, spec in ALT_MANAGER_DEBT_PATTERNS.items():
        lines.append(f"        WHEN {_alt_debt_carveout_qualifies_sql(term, spec)} THEN 'Manager Debt Exposure'")
    lines.append("        ELSE NULL END")
    return "\n".join(lines)


def _alt_debt_carveout_instrument_type_sql() -> str:
    """asset_type (instrument type) CASE, e.g. 'Senior Notes'/'CMBS'/'ABS',
    per manager's instrument_type_rules with instrument_type_default as the
    per-manager fallback."""
    lines = ["CASE"]
    for term, spec in ALT_MANAGER_DEBT_PATTERNS.items():
        qualifies = _alt_debt_carveout_qualifies_sql(term, spec)
        for pattern, label in spec["instrument_type_rules"]:
            pat_sql = pattern.replace("'", "''")
            lines.append(
                f"        WHEN {qualifies} AND regexp_like(lower(s.raw_entity_name), '{pat_sql}') THEN '{label}'"
            )
        default = spec["instrument_type_default"].replace("'", "''")
        lines.append(f"        WHEN {qualifies} THEN '{default}'")
    lines.append("        ELSE NULL END")
    return "\n".join(lines)


def _alt_debt_carveout_manager_sql() -> str:
    """matched_manager_name CASE for ALT_MANAGER_DEBT_PATTERNS."""
    lines = ["CASE"]
    for term, spec in ALT_MANAGER_DEBT_PATTERNS.items():
        name = spec["manager_name"].replace("'", "''")
        lines.append(f"        WHEN {_alt_debt_carveout_qualifies_sql(term, spec)} THEN '{name}'")
    lines.append("        ELSE NULL END")
    return "\n".join(lines)


def _alt_debt_carveout_method_sql() -> str:
    """classification_method CASE for ALT_MANAGER_DEBT_PATTERNS."""
    lines = ["CASE"]
    for term, spec in ALT_MANAGER_DEBT_PATTERNS.items():
        suffix = term.replace(" ", "_")
        lines.append(f"        WHEN {_alt_debt_carveout_qualifies_sql(term, spec)} THEN 'debt_carveout_v1:{suffix}'")
    lines.append("        ELSE NULL END")
    return "\n".join(lines)


def _alt_brand_case_sql(value_index: int, column: str = "raw_entity_name") -> str:
    """Build a CASE expression picking ALT_BRAND_PATTERNS[*][value_index]
    (1=asset_type, 2=asset_class) for the first brand term found in
    `column`, honoring ALT_BRAND_TERM_OVERRIDES. Mirrors _alt_case_sql()
    above so the two stay easy to compare/audit side by side."""
    lines = ["CASE"]
    lines += _alt_brand_when_lines([
        (term, "'" + (asset_type if value_index == 1 else asset_class).replace("'", "''") + "'")
        for term, asset_type, asset_class in ALT_BRAND_PATTERNS
    ], column)
    lines.append("        ELSE NULL END")
    return "\n".join(lines)


def _alt_brand_method_case_sql(column: str = "raw_entity_name", method_prefix: str = "manual:brand_match:") -> str:
    """Build the classification_method CASE for ALT_BRAND_PATTERNS. Kept
    separate from _alt_brand_case_sql since the method string is derived
    from the term itself (not a stored column), unlike asset_type/asset_class.
    `method_prefix` lets the sponsor-name fallback pass tag its rows
    distinctly (manual:sponsor_brand_match:*) from entity-name brand matches."""
    lines = ["CASE"]
    items = []
    for term, _asset_type, _asset_class in ALT_BRAND_PATTERNS:
        suffix = (
            term.replace(" ", "_").replace(",", "").replace("&", "and")
                .replace(".", "").replace("'", "")
        )
        items.append((term, f"'{method_prefix}{suffix}'"))
    lines += _alt_brand_when_lines(items, column)
    lines.append("        ELSE NULL END")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Manager/sponsor crosswalk for alternatives rows. Distinct from asset_class/
# asset_type classification: applies to ANY routed row (keyword- or brand-
# matched), so a row like "Frazier Healthcare Growth Buyout Fund VIII LP"
# (caught by the keyword router via "buyout fund", never touching
# ALT_BRAND_PATTERNS) still gets a manager label if the brand name is present.
# Reuses the same 55-manager term list as ALT_BRAND_PATTERNS so the two never
# drift apart on which brands are recognized.
#
# Display-string resolution order per term, aligned with CIT's canon.json
# dictionary (ai-cit Glue job, core-data-platform) so the same real manager
# doesn't get two different spellings depending on which table/pipeline
# routed the row (e.g. HarbourVest Partners showing as "HARBOURVEST" in CIT
# but "Harbourvest Partners" in ALT prior to this alignment):
#   1. ALT_MANAGER_OVERRIDES  -- hand-researched, ALT-specific (fund-brand-
#      to-true-manager resolutions that canon.json has no reason to carry,
#      e.g. "madison core property" -> "NYL Investors")
#   2. canon.json (S3, same CANON_BUCKET/CANON_KEY as ai-cit)
#   3. term.title() -- last-resort naive casing
# ---------------------------------------------------------------------------
ALT_MANAGER_OVERRIDES: Dict[str, str] = {
    # Changed 2026-10-27 (per user request): acquired firms keep their OWN name here
    # (Oaktree, Landmark, AlpInvest, Black Creek, Tennenbaum/TCP, Alcentra, GoldPoint,
    # Hancock). Today's parent is set in manager_parent_name from default.firm_acquisitions
    # by src/apply_firm_parents.py; the older "roll up to the parent" comments below are superseded.
    "gso": "Blackstone Credit",
    # Renamed 2026-10-08 (facets_full_values_4.txt round 5 review, R706):
    # ALT_BRAND_TERM_OVERRIDES["onex"] above already restricts this bare term
    # to only ever fire on the literal substring "onex partners", so the
    # plain "Onex" display name was never actually reachable -- corrected to
    # match what it really resolves. Also makes R706's proposed "onex
    # partners" -> "Onex Partners" entry redundant; not added separately.
    "onex": "Onex Partners",
    # Changed 2026-10-22 (per user request): Ares acquired Landmark Partners
    # in 2021 -- rolled up to the parent, same convention as Oaktree ->
    # Brookfield. Orchard Landmark / Landmark Infrastructure are carved out
    # ahead of this term in ALT_BRAND_PATTERNS.
    "landmark": "Landmark Partners",
    "orchard landmark": "Orchard Global Asset Management",
    "landmark infrastructure": "Landmark Infrastructure Partners",
    # Added 2026-10-22 (per user request): AlpInvest Partners is owned by
    # Carlyle (since 2011); Black Creek Industrial REIT became Ares
    # Industrial Real Estate after Ares acquired Black Creek (2021).
    "alpinvest": "AlpInvest Partners",
    "black creek industrial": "Black Creek Group",
    # 2026-10-22: ALT_PARENT_BRAND_PATTERNS strategy terms.
    "ares real estate": "Ares Management",
    "ares us real estate": "Ares Management",
    "ares industrial": "Ares Management",
    "ares senior direct": "Ares Management",
    "ares sdl": "Ares Management",
    "ares private credit": "Ares Management",
    "ares pcs": "Ares Management",
    "ares pathfinder": "Ares Management",
    "ares global multi": "Ares Management",
    "ares multi": "Ares Management",
    "ares credit": "Ares Management",
    "ares strategic income": "Ares Management",
    "ares diversified credit": "Ares Management",
    "ares difersified credit": "Ares Management",
    "ares dynamic credit": "Ares Management",
    "apollo natural resource": "Apollo Global Management",
    "apollo total return": "Apollo Global Management",
    "apollo accord": "Apollo Global Management",
    "apollo debt": "Apollo Global Management",
    "apollo diversified credit": "Apollo Global Management",
    "apollo credit": "Apollo Global Management",
    "apollo asset backed": "Apollo Global Management",
    "apollo euro principal finance": "Apollo Global Management",
    "apollo atlas": "Apollo Global Management",
    "carlyle property": "Carlyle Group",
    "carlyle realty": "Carlyle Group",
    "carlyle power": "Carlyle Group",
    "carlyle infrastructure": "Carlyle Group",
    "carlyle credit": "Carlyle Group",
    "carlyle tactical": "Carlyle Group",
    "carlyle direct lending": "Carlyle Group",
    "carlyle energy mezzanine": "Carlyle Group",
    "tennenbaum": "Tennenbaum Capital Partners",
    "owl rock": "Blue Owl Capital",
    "ipi data center": "IPI Partners",
    "spf securitized products": "SPF Investment Management",
    "ara core property": "American Realty Advisors",
    "american core realty": "American Realty Advisors",
    "madison core property": "NYL Investors",
    "davidson kempner": "Davidson Kempner Capital Management",
    "farallon": "Farallon Capital Management",
    "entrustpermal": "EnTrust Global",
    "bridgewater": "Bridgewater Associates",
    "digitalbridge": "DigitalBridge",
    "towerbrook": "TowerBrook Capital Partners",
    "grosvenor wilmore": "GCM Grosvenor",
    "goldentree": "GoldenTree Asset Management",
    "encap": "EnCap Investments",
    "ta realty": "TA Realty",
    "gtcr": "GTCR",
    "hellman": "Hellman & Friedman",
    "golden tree": "GoldenTree Asset Management",
    "washington capital reef": "Washington Capital Management",
    "washington capital": "Washington Capital Management",
    "peak rock capital credit": "Peak Rock Capital",
    "peak rock capital": "Peak Rock Capital",
    "tcw direct lending": "TCW",
    # Added 2026-10-06: manager_canonical_hierarchy round-3 collapse (see
    # project_manager_canonicalization memory) -- these terms previously had
    # no override and fell through to canon.json/.title(), producing raw/
    # inconsistent display names ("Gcm Grosvenor", "Boyd Watterson", "Ullico",
    # "Brookfield Cap Ptnrs", etc.) that the live table's 623-row backfill UPDATE
    # already corrected retroactively. These entries make new rows resolve to
    # the same canonical name directly, so the backfill doesn't have to be
    # re-run after every future load.
    "alcentra": "Alcentra",
    "basalt": "Basalt Infrastructure Partners",
    "clearlake capital": "Clearlake Capital Group",
    "eagle point": "Eagle Point Credit Management",
    "frazier": "Frazier Healthcare Partners",
    "gcm grosvenor": "GCM Grosvenor",
    "goldpoint partners": "GoldPoint Partners",
    "hancock natural resource group": "Hancock Natural Resource Group",
    "intercontinental": "Intercontinental Real Estate Corporation",
    # "kayne anderson" (Infrastructure Fund asset_type) targets Kayne Anderson
    # Capital Advisors' energy/infra funds -- a different firm from Kayne
    # Anderson Rudnick Investment Management (Virtus-owned equity SMA manager).
    # canon.json previously resolved this bare term to "Kayne Anderson Rudnick",
    # which looks like a conflation of the two distinct firms; forcing the
    # correct firm here per 2026-10-06 decision (not yet re-verified against
    # the underlying rows -- see project_manager_canonicalization memory).
    "kayne anderson": "Kayne Anderson Capital Advisors",
    # Changed 2026-10-07 (per user request): Oaktree Capital Management has
    # been majority-owned/controlled by Brookfield since 2019. Rolling the
    # subsidiary's narrow phrase term up to the parent's canonical name here,
    # same convention already used for "tennenbaum" -> "BlackRock". Paired
    # with the new bare "oaktree" entry below so ALL Oaktree rows (not just
    # ones literally containing "capital") resolve to one consistent name.
    "oaktree capital": "Oaktree Capital Management",
    "ullico": "Ullico Investment Advisors",
    "windjammer capital": "Windjammer Capital Investors",
    "copperwood": "Copperwood Asset Management",
    "ironwood": "Ironwood Capital Management",
    "horsley bridge": "Horsley Bridge Partners",
    "balyasny": "Balyasny Asset Management",
    "primavera capital": "Primavera Capital Group",
    "whitebox": "Whitebox Advisors",
    "systematica": "Systematica Investments",
    "alphadyne": "AlphaDyne Asset Management",
    "vitruvian": "Vitruvian Partners",
    "boyd watterson": "Boyd Watterson Asset Management",
    "waud capital": "Waud Capital Partners",
    "patriot financial": "Patriot Financial Partners",
    "cendana": "Cendana Capital",
    "american securities partners": "American Securities",
    "green equity investors": "Leonard Green & Partners",
    "coller credit": "Coller Capital",
    "forest investment advisors": "Forest Investment Associates",
    "brookfield capital partners": "Brookfield Asset Management",
    "brookfield cap ptnrs": "Brookfield Asset Management",
    "brookfield special investments": "Brookfield Asset Management",
    "brookfield strategic re": "Brookfield Asset Management",
    "brookfield infra fund": "Brookfield Asset Management",
    "cbre us logistics partners": "CBRE Investment Management",
    "cbre gip": "CBRE Investment Management",
    "cbre strategic ptr": "CBRE Investment Management",
    "cbre strategic partners": "CBRE Investment Management",
    "adams street partnership": "Adams Street Partners",
    "adams street co-investment": "Adams Street Partners",
    "blackrock": "BlackRock",
    # Brand-router default (term.title()) previously diverged from the
    # debt-carveout manager_name for these two terms (ALT_MANAGER_DEBT_
    # PATTERNS above uses "Blue Owl Capital"/"Starwood Capital Group"),
    # producing two matched_manager_name spellings for the same firm
    # depending on which pass classified a given row. Confirmed via
    # 2026-09-27 web + raw-data research that both spellings refer to one
    # firm in each case; aligning here so future rows agree regardless of
    # which pass routes them. See project_dcio_alternatives_router memory.
    "blue owl": "Blue Owl Capital",
    "starwood": "Starwood Capital Group",
    # Added 2026-10-06: these four have full-phrase terms in ALT_BRAND_PATTERNS
    # already ("ares management", "corbin capital", "crescent capital"), but the
    # 78.6%-of-rows ALT ledger missing-manager-record audit found most real rows
    # for these managers don't include that qualifier word (e.g. "Ares Multi-
    # Credit Fund LLC", "Corbin ERISA Opportunity Fund LP", "Crescent Direct
    # Lending"). Bare terms below (ALT_MANAGER_ONLY_TERMS) catch those for
    # matched_manager_name only -- deliberately NOT added to ALT_BRAND_PATTERNS
    # itself so the asset-class router keeps using the existing, narrower,
    # already-verified phrase for asset_type/asset_class assignment. canon.json
    # has no bare "ARES"/"CORBIN"/"CRESCENT"/"IFM" token (by design, to avoid
    # collisions in CIT/MF's broader matching), so these resolve here instead.
    "ares": "Ares Management",
    "corbin": "Corbin Capital Partners",
    "crescent": "Crescent Capital Group",
    "ifm": "IFM Investors",
    # Added 2026-10-06: no-match-bucket review (see project_manager_
    # canonicalization memory) -- $206.9M/23 rows of real KKR fund names
    # (KKR Diversified Core Infrastructure, KKR Global Infrastructure IV,
    # KKR Asia Real Estate Partners, etc.) had zero override entry and
    # zero matched_manager_name. "kkr" is bare/3-char so word-boundary
    # protected below, same defensive treatment as "ifm"/"aqr".
    "kkr": "KKR",
    # Alexandria Real Estate Equities (NYSE: ARE) is a publicly-traded REIT
    # held directly as a stock/bond security in these plans, not a fund
    # sponsor -- $149.6M/259 rows, all unmatched. Mapped to itself since
    # there's no external "manager" relationship to resolve to; term is the
    # two-word phrase (not bare "alexandria") to stay unambiguous.
    "alexandria real estate": "Alexandria Real Estate Equities",
    # Added 2026-10-06: Cohen & Steers Real Estate Securities / Global
    # Infrastructure funds had zero override entry -- 238 rows/$81.4M,
    # zero matched_manager_name. Bare "cohen" is safe as a plain substring
    # (no word-boundary needed): verified against live raw_entity_name data,
    # the only two non-"cohen steers"/"cohen & steers" spellings that contain
    # "cohen" are "Cohen & Steer Real Estate" and "COHEN STRS REAL ESTATE SEC"
    # -- both still Cohen & Steers, just further misspellings. No collisions.
    "cohen": "Cohen & Steers",
    # Added 2026-10-06: DFA / Dimensional Fund Advisors Real Estate Securities
    # funds had zero override entry -- 173 rows, zero matched_manager_name.
    # Two terms needed: some variants say only "DFA" (e.g. "DFA Real Estate
    # Secs Port Ins"), others say only "Dimensional..." with no "DFA" at all
    # (e.g. "Dimensional US Real Estate ETF"). "dfa" is bare/3-char so
    # word-boundary protected below, same as kkr/ifm/aqr/ares. "dimensional"
    # verified as a safe plain substring -- no non-Dimensional-Fund-Advisors
    # collisions found in live data.
    "dfa": "Dimensional Fund Advisors",
    "dimensional": "Dimensional Fund Advisors",
    # Added 2026-10-06: DWS RREEF Real Estate Securities funds had zero
    # override entry -- 59 rows, zero matched_manager_name. "rreef" verified
    # as a safe plain substring (distinctive brand term, no collisions).
    "rreef": "DWS RREEF",
    # Added 2026-10-06: Fidelity Real Estate / Advisor Real Estate / VIP Real
    # Estate / Infrastructure funds had zero override entry -- 95 rows, zero
    # matched_manager_name. Bare "fidelity" verified as a safe plain substring
    # against live data: checked specifically for unrelated "Fidelity
    # National"/"Fidelity Bond"/"Fidelity & (and) Guaranty" entities and found
    # zero such rows in plan_alternatives_history -- every "fidelity" row is a
    # genuine Fidelity Investments fund.
    "fidelity": "Fidelity Investments",
    # Added 2026-10-06: Global Infrastructure Partners (GIP) had zero override
    # entry -- 24 rows, zero matched_manager_name. Bare "global infrastructure"
    # was rejected as unsafe: it collides with IFM ("IFM Global
    # Infrastructure..."), KKR ("KKR GLOBAL INFRASTRUCTURE IV"), Cohen & Steers
    # ("Cohen Steers Global Infrastructure Fund..."), ISQ ("ISQ Global
    # Infrastructure Fund..."), and DWS ("DWS Global Infrastructure Fund...").
    # The narrower "global infrastructure part" substring (catches "PARTNERS"
    # and the abbreviated "PART IVAB"/"PARTIV" spellings) was verified against
    # live data to have zero collisions with any of the above managers.
    "global infrastructure part": "Global Infrastructure Partners",
    # Added 2026-10-07 per user request, verified against live data (batch3/
    # batch4 checks): each term below had either zero override entry or a
    # too-narrow existing term, with genuine unmatched rows in
    # plan_alternatives_history and no false-positive collisions found.
    #
    # Nuveen: canon.json already resolves bare "tiaa" -> "Nuveen" (confirmed
    # live), so TIAA needed no fix. This bare "nuveen" term catches the
    # separate "Nuveen Real Estate..." rows that don't also say "TIAA".
    "nuveen": "Nuveen",
    "american century": "American Century Investments",
    # User said "apollo global" -- using the firm's actual formal name.
    "apollo": "Apollo Global Management",
    # C&S must be listed/checked before "fidelity" in ALT_MANAGER_ONLY_TERMS
    # (CASE order = list order) -- fixes a bug from the "fidelity" backfill
    # above, which plain-substring-matched 2 rows that are actually Cohen &
    # Steers funds nested inside Fidelity BrokerageLink/Fidelity Management
    # Trust Co platform wrappers ("Fidelity Brokeragelink C&S Real Estate Z",
    # "Fidelity Management Trust Company C & S Real Estate A").
    "c&s": "Cohen & Steers",
    "c & s": "Cohen & Steers",
    # Narrower genuine-gap terms added first, same pattern used for "global
    # infrastructure part", before the bare term below existed.
    "brookfield premier re": "Brookfield Asset Management",
    "brookfield us premier real estate": "Brookfield Asset Management",
    "brookfield real estate solutions": "Brookfield Asset Management",
    "brookfield reit": "Brookfield Asset Management",
    # Bare "brookfield" (added 2026-10-07, per explicit user request after
    # reviewing the live rows it catches): collides with publicly-traded
    # Brookfield Infrastructure Partners/Corp (BIP/BIPC) stock/bond/preferred
    # holdings -- confirmed live (13 rows, ~$8.6M) -- which get tagged
    # "Brookfield Asset Management" as matched_manager_name even though
    # they're direct public-security holdings, not a plan-menu fund managed
    # by Brookfield. Deliberately kept OUT of ALT_BRAND_PATTERNS (same as
    # "cbre"/"pimco"/"principal" above) so this never forces an asset_type/
    # asset_class guess onto a new staging row -- manager-name-only risk,
    # same reasoning as the Crestline/Viking Global/Cerberus exclusion.
    "brookfield": "Brookfield Asset Management",
    # Carlyle's actual formal name is "The Carlyle Group", not "Carlyle
    # Global" (no such entity) -- using the correct name; all live rows are
    # genuine Carlyle fund variants, no collisions found.
    "carlyle": "Carlyle Group",
    # User asked for literal "CBRE to CBRE" (not "CBRE Investment
    # Management") -- honoring that. The 4 narrow cbre-* terms above already
    # take priority (checked first, in ALT_BRAND_PATTERNS) so those specific
    # institutional funds keep the fuller "CBRE Investment Management" name;
    # this bare term only catches everything else (retail CBRE-branded
    # mutual fund share classes). Excludes "cbre group" rows ("CBRE Group
    # Real estate investment trust") since those look like the publicly-
    # traded CBRE Group Inc (NYSE: CBRE) stock, not a fund relationship.
    "cbre": "CBRE",
    "harbourvest": "HarbourVest Partners",
    # 3-char acronym, word-boundary protected below (see
    # ALT_MANAGER_ONLY_WORD_BOUNDARY_TERMS) same as kkr/dfa/ares/ifm/aqr.
    "hcp": "HCP",
    # Broader than the existing "neuberger berman" ALT_BRAND_PATTERNS term,
    # which is deliberately allowlist-scoped to specific institutional
    # product lines (crossroads/secondary opp/private debt/CLO/putwrite) to
    # keep retail mutual funds out of the asset-class router. This bare term
    # is for matched_manager_name only and is unrestricted, so retail
    # Neuberger Berman Real Estate share classes also get the name. Using
    # bare "neuberger" (not "neuberger berman") since several live variants
    # drop "Berman" entirely (e.g. "Neuberger Real Estate R6") -- no
    # unrelated "Neuberger"-branded manager found in the data.
    "neuberger": "Neuberger Berman",
    # Bare "oaktree" (see "oaktree capital" rename above for rationale) --
    # catches the many Oaktree fund variants that don't say "capital".
    "oaktree": "Oaktree Capital Management",
    # Verified against live data (scratchpad pimco_principal_check.sql):
    # every "pimco"/"principal" row is a genuine PIMCO / Principal Financial
    # Group / Principal Real Estate Investors fund -- no collisions found.
    "pimco": "PIMCO",
    # Fixed 2026-10-08 (facets_full_values_4.txt round 5 review): this had
    # been plain "Principal" since round 1 while every phrase variant below
    # ("princial real estate", "pri real estate", "pgi us real estate", etc.)
    # resolves to "Principal Asset Management" -- round 5's "prinicpal" typo
    # term surfaced the inconsistency. Aligned to match.
    "principal": "Principal Asset Management",

    # --- 2026-10-07: facets_full_values.txt 551-rule candidate audit ---
    # (matched_manager_name IS NULL backfill; see analysis_551_results.json)
    "asb": "ASB Real Estate Investments",
    "allegiance real estate": "ASB Real Estate Investments",
    "vanguard": "Vanguard",
    "dws": "DWS",
    "prin real estate": "Principal",
    "spdr": "State Street Investment Management",
    "t rowe price": "T. Rowe Price",
    "t iaa": "Nuveen",
    "teachers insurance": "Nuveen",
    "cref real estate": "Nuveen",
    "college retirement equities": "Nuveen",
    "tcp direct lending": "Tennenbaum Capital Partners",
    "vpc asset": "Victory Park Capital",
    "credit suisse real estate": "Credit Suisse",
    "bpea strategic healthcare": "Baring Private Equity Asia",
    "ifmglobalinfrastructureuslp": "IFM Investors",
    "mfs global real estate": "MFS Investment Management",
    "mfs vitt": "MFS Investment Management",
    "duff phlp": "Duff & Phelps Investment Management",
    "duff phil": "Duff & Phelps Investment Management",
    "centersquare": "CenterSquare Investment Management",
    "centersquarreal": "CenterSquare Investment Management",
    "centersquared": "CenterSquare Investment Management",
    "ironsides": "Constitution Capital Partners",
    "private equity core fund": "50 South Capital",
    "private advisors": "Apogem Capital",
    "private adv small co": "Apogem Capital",
    "pa small company private equity": "Apogem Capital",
    "peg global private": "J.P. Morgan Asset Management",
    "iif erisa": "J.P. Morgan Asset Management",
    "us real estate investment fund": "Intercontinental Real Estate Corporation",
    "u s real estate investment fund": "Intercontinental Real Estate Corporation",
    "us real estate invt fund": "Intercontinental Real Estate Corporation",
    "us real estate invest fund": "Intercontinental Real Estate Corporation",
    "baron": "Baron Capital",
    "john hancock real estate": "John Hancock",
    "jh real estate": "John Hancock",
    "jhlic usa": "John Hancock",
    "hancock us real estate": "John Hancock",
    "john hancock variable insurance": "John Hancock",
    "john hancock funds ii real estate": "John Hancock",
    "john hancock usa real estate": "John Hancock",
    "john hancock infrastructure": "John Hancock",
    "john hancockinfrastructure": "John Hancock",
    "tenzing": "Tenzing",
    "allegience real estate": "ASB Real Estate Investments",
    "mesa west": "Mesa West Capital",
    "iron point": "Iron Point Partners",
    "kps special": "KPS Capital Partners",
    "kps": "KPS Capital Partners",
    "hig": "H.I.G. Capital",
    "h i g": "H.I.G. Capital",
    "dune real estate": "Dune Real Estate Partners",
    "heitman": "Heitman",
    "angelo gordon": "Angelo Gordon",
    "alinda": "Alinda Capital Partners",
    "westbrook real estate": "Westbrook Partners",
    "westport capital": "Westport Capital Partners",
    "walton street": "Walton Street Capital",
    "walton st": "Walton Street Capital",
    "sequoia capital": "Sequoia Capital",
    "sequoia cap": "Sequoia Capital",
    "sequoia us": "Sequoia Capital",
    "sequoia use": "Sequoia Capital",
    "sequoia global": "Sequoia Capital",
    "schroder": "Schroders",
    "schroders": "Schroders",
    "sculptor": "Sculptor Capital Management",
    "sculptore": "Sculptor Capital Management",
    "sculpter": "Sculptor Capital Management",
    "tiger infrastructure": "Tiger Infrastructure Partners",
    "stoltz": "Stoltz Real Estate Partners",
    "rmwc": "RMWC",
    "orion european real estate": "Orion Capital Managers",
    "mason wells": "Mason Wells",
    "icg": "ICG",
    "first eagle direct lending": "First Eagle Investments",
    "fort washington": "Fort Washington Investment Advisors",
    "gtis": "GTIS Partners",
    "corten real estate": "Corten Real Estate",
    "capital international private equity": "Capital Group",
    "capital intl private equity": "Capital Group",
    "centerbridge": "Centerbridge Partners",
    "cerberus": "Cerberus Capital Management",
    "cerebrus": "Cerberus Capital Management",
    "advent intl": "Advent International",
    "advent latin american": "Advent International",
    "andreessen horowitz": "Andreessen Horowitz",
    "aew": "AEW",
    "angel oak": "Angel Oak Capital Advisors",
    "artemis real estate": "Artemis Real Estate Partners",
    "wheelock street": "Wheelock Street Capital",
    "waterland private equity": "Waterland Private Equity",
    "waterland private equityfund": "Waterland Private Equity",
    "wp global": "WP Global Partners",
    "vortus": "Vortus Investments",
    "unicorn partners": "Unicorn Partners",
    "zouk": "Zouk Capital",
    "us venture partners": "U.S. Venture Partners",
    "white oak": "White Oak Global Advisors",
    "windjammer": "Windjammer Capital Investors",
    "xenon private equity": "Xenon Private Equity",
    "yorktown energy": "Yorktown Partners",
    "urban american real estate": "Urban American",
    "valinor cap": "Valinor Management",
    "waterfall victoria": "Waterfall Asset Management",
    "unigestion": "Unigestion",
    "union capital": "Union Capital",
    "turn river": "Turn River Capital",
    "turnbridge real estate": "Turnbridge Equities",
    "verdane": "Verdane",
    "weathergage": "Weathergage Capital",
    "veritas capital": "Veritas Capital",
    "versant venture": "Versant Ventures",
    "versus capital": "Versus Capital",
    "tpg real estate partners": "TPG",
    "venrock": "Venrock",
    "arena short duration": "Arena Investors",
    "two sigma": "Two Sigma",
    "volition capital": "Volition Capital",
    "volition vpension": "Volition Capital",
    "wynnchurch": "Wynnchurch Capital",
    "yucaipa": "Yucaipa Companies",
    "sterling group partners": "The Sterling Group",
    "tailwater": "Tailwater Capital",
    "strategic value ss": "Strategic Value Partners",
    "sdc diof": "SDC Capital Partners",
    "think investment": "Think Investments",
    "think investments": "Think Investments",
    "think invt": "Think Investments",
    "seer cre": "SEER Capital Management",
    "sei private": "SEI",
    "sei gpa": "SEI",
    "sei cit": "SEI",
    "scout energy": "Scout Energy Partners",
    "seidler equity": "Seidler Equity Partners",
    "sandbrook": "Sandbrook Capital",
    "sango capital": "Sango Capital",
    "sango pe": "Sango Capital",
    "tiff private equity": "TIFF Investment Management",
    "senator global": "Senator Investment Group",
    "sentinel real estate": "Sentinel Real Estate Corporation",
    "ta associates": "TA Associates",
    "silver creek": "Silver Creek Capital Management",
    "silver creekspecial": "Silver Creek Capital Management",
    "silver hill": "Silver Hill Energy Partners",
    "silver oak": "Silver Oak Services Partners",
    "silverpeak": "Silverpeak",
    "tiger pacific": "Tiger Pacific Capital",
    "singerman real estate": "Singerman Real Estate",
    "town lane real estate": "Town Lane",
    "sk capital": "SK Capital Partners",
    "skybridge": "SkyBridge Capital",
    "slate canada": "Slate Asset Management",
    "slate canadian": "Slate Asset Management",
    "sona credit": "Sona Asset Management",
    "soroban": "Soroban Capital Partners",
    "southern cross latin america": "Southern Cross Group",
    "varde": "Varde Partners",
    "ti platform": "TI Platform",
    "teng yue": "Teng Yue Partners",
    "scale ventures": "Scale Venture Partners",
    "torchlight debt": "Torchlight Investors",
    "stellus private credit": "Stellus Capital Management",
    "stepstone": "StepStone Group",
    "rialto real estate": "Rialto Capital",
    "accomplice fortuity": "Accomplice",
    "adams street": "Adams Street Partners",
    "rockland power": "Rockland Capital",
    "proa buyout": "PROA Capital",
    "riverrock european": "RiverRock",
    "rockwood capital": "Rockwood Capital",
    "3i europartner": "3i",
    "prospect venture": "Prospect Venture Partners",
    "regents gate": "Regents Gate Capital",
    "quantum energy": "Quantum Capital Group",
    "quantum parallel": "Quantum Capital Group",
    "ridgewood energy": "Ridgewood Energy",
    "riverside strategic capital": "The Riverside Company",
    "raith real estate": "Raith Capital Partners",
    "raven rpm": "Raven Capital Management",
    "rcp direct": "RCP Advisors",
    "rcp fund": "RCP Advisors",
    "rcp xii": "RCP Advisors",
    "rcp xiii": "RCP Advisors",
    "rcp xiv": "RCP Advisors",
    "rcp xv": "RCP Advisors",
    "rcp xvi": "RCP Advisors",
    "sun mountain private credit": "Sun Mountain Capital",
    "related real estate": "Related Fund Management",
    "renaissance venture capital": "Renaissance Venture Capital",
    "ridgemount equity": "Ridgemont Equity Partners",
    "bridge workforce": "Bridge Investment Group",
    "riverstone global energy": "Riverstone Holdings",
    "cross ocean": "Cross Ocean Partners",
    "boundary creek": "Boundary Creek Advisors",
    "inflexion": "Inflexion",
    "patria infrastructure": "Patria Investments",
    "patria private equity": "Patria Investments",
    "patria brazilian": "Patria Investments",
    "patriabrazilian": "Patria Investments",
    "portfolio advisors": "Portfolio Advisors",
    "palatine real estate": "Palatine Private Equity",
    "matrix capital": "Matrix Capital Management",
    "monarch capital partners": "Monarch Alternative Capital",
    "moorfield": "Moorfield Group",
    "mountgrange": "Mountgrange",
    "msd real estate": "MSD Partners",
    "multiples private equity": "Multiples Alternate Asset Management",
    "park st cap": "Park Street Capital",
    "pemberton strategic": "Pemberton Asset Management",
    "permal private equity": "Permal",
    "pinebridge": "PineBridge Investments",
    "locust point": "Locust Point Capital",
    "nch agribusiness": "NCH Capital",
    "new mountain private credit": "New Mountain Capital",
    "park presidio": "Park Presidio Capital",
    "novaquest": "NovaQuest Capital Management",
    "northwood real estate": "Northwood Investors",
    "penn square global": "Penn Square Real Estate Group",
    "oakley capital": "Oakley Capital",
    "pitango venture": "Pitango",
    "primavera spring": "Primavera Capital Group",
    "ocp asia": "OCP Asia",
    "onyxpoint": "OnyxPoint Global Management",
    "opera smallcap": "Opera",
    "libremax": "LibreMax Capital",
    "lubertadler": "Lubert-Adler Partners",
    "icon infrastructure": "icon Infrastructure",
    "idg china venture": "IDG Capital",
    "imm rosegold": "IMM Private Equity",
    "indaba capital": "Indaba Capital Management",
    "innovatus": "Innovatus Capital Partners",
    "insight venture": "Insight Partners",
    "kinterra": "Kinterra Capital",
    "instaragf": "Instar",
    "highvista": "HighVista Strategies",
    "junto offshore": "Junto Capital Management",
    "jadian real estate": "Jadian Capital",
    "hosen private equity": "Hosen Capital",
    "hines": "Hines",
    "hirtle callaghan": "Hirtle Callaghan",
    "lindsell train": "Lindsell Train",
    "lombard odier": "Lombard Odier",
    "jlc infrastructure": "JLC Infrastructure",
    "jmi equity": "JMI Equity",
    "luxor capital": "Luxor Capital Group",
    "m esirow": "Mesirow",
    "m onroe capital": "Monroe Capital",
    "madison international real estate": "Madison International Realty",
    "mainsail": "Mainsail Partners",
    "madison realty": "Madison Realty Capital",
    "entrust cap": "EnTrust Global",
    "entrust capital": "EnTrust Global",
    "eqt infrastructure": "EQT",
    "grain infrastructure": "Grain Management",
    "greenbriar equity": "Greenbriar Equity Group",
    "grosvenor infrastructure": "GCM Grosvenor",
    "grosvenor institutional": "GCM Grosvenor",
    "grosvenor real estate": "GCM Grosvenor",
    "gcmgrosvenor": "GCM Grosvenor",
    "gcm strat invest": "GCM Grosvenor",
    "grosvenor private credit": "GCM Grosvenor",
    "harbert": "Harbert Management Corporation",
    "ember infrastructure": "Ember Infrastructure",
    "capman nordic": "CapMan",
    "fengate infrastructure": "Fengate Asset Management",
    "golub capital": "Golub Capital",
    "fir tree real estate": "Fir Tree Partners",
    "firebolt ventures": "Firebolt Ventures",
    "five points small buyout": "Five Points Capital",
    "hbk": "HBK Capital Management",
    "fortress credit": "Fortress Investment Group",
    "fortress lending": "Fortress Investment Group",
    "fortress real estate opportunities": "Fortress Investment Group",
    "foundry venture": "Foundry Group",
    "francisco beyondtrust": "Francisco Partners",
    "freeman spogli": "Freeman Spogli",
    "eig energy": "EIG",
    "graham absolute return": "Graham Capital Management",
    "great hill equity": "Great Hill Partners",
    "garda fixed income": "Garda Capital Partners",
    "one river": "One River Asset Management",
    "harrison st project": "Harrison Street",
    "hidden harbor": "Hidden Harbor Capital Partners",
    "gauge capital": "Gauge Capital",
    "anacap": "AnaCap",
    "cim infrastructure": "CIM Group",
    "bdcm offshore": "Black Diamond Capital Management",
    "broad peak": "Broad Peak Investment Advisers",
    "blue torch": "Blue Torch Capital",
    "darwin private equity": "Darwin Private Equity",
    "alcion real estate": "Alcion Ventures",
    "consonance private equity": "Consonance Capital Partners",
    "panco strategic": "Panco Management",
    "camber capital": "Camber Capital Management",
    "dsf multi family": "DSF Group",
    "dsf multifamily": "DSF Group",
    "berkeley partners": "Berkeley Partners",
    "capitala private credit": "Capitala Group",
    "capitalworks private equity": "Capitalworks",
    "clearlake opportunities": "Clearlake Capital",
    "climate adaptive infrastructure": "Climate Adaptive Infrastructure",
    "carmel partners": "Carmel Partners",
    "castlelake": "Castlelake",
    "coller secondaries": "Coller Capital",
    "commonfund": "Commonfund",
    "contrarian distressed": "Contrarian Capital Management",
    "crestline": "Crestline Investors",
    "cat rock": "Cat Rock Capital Management",
    "cyrus opportunities": "Cyrus Capital Partners",
    "blackchamber": "BlackChamber Group",
    "charles river partners": "Charles River Ventures",
    "chicago pacific founders": "Chicago Pacific Founders",
    "dunedin buyout": "Dunedin",
    "alpstone": "Alpstone Capital",
    "400 capital": "400 Capital Management",
    "36 south kohinoor": "36 South Capital Advisors",
    "apax partners": "Apax Partners",
    "776 fund": "Seven Seven Six",
    "776 arete": "Seven Seven Six",
    "abbott capital": "Abbott Capital Management",
    "angeles private credit": "Angeles Investment Advisors",
    "abs direct equity": "ABS Investment Management",
    "abs opp": "ABS Investment Management",
    "abs directional": "ABS Investment Management",
    "aetos capital": "Aetos Capital",
    "aua private equity": "AUA Private Equity Partners",
    "asia alternatives": "Asia Alternatives",
    "bain capital": "Bain Capital",
    "balance point": "Balance Point Capital",
    "balance legal": "Balance Legal Capital",
    "agellus": "Agellus Capital",
    "agilitas": "Agilitas",
    "axium": "Axium Infrastructure",
    "bailard": "Bailard",
    "viking global": "Viking Global Investors",
    "american realty": "American Realty Advisors",
    "vgslx": "Vanguard",
    "1vgslx": "Vanguard",
    "massachusetts financial services": "MFS Investment Management",
    "duff phelps": "Duff & Phelps Investment Management",
    "vrts dp": "Duff & Phelps Investment Management",
    "janus henderson": "Janus Henderson",
    "dw s r real estate": "DWS",
    "deutsche real estate": "DWS",
    "deutsche funds deutsche real estate": "DWS",
    "deutsche bank real estate": "DWS",
    "ishares": "BlackRock",
    "blrk global": "BlackRock",
    "blrk": "BlackRock",
    "blackrck": "BlackRock",
    "br real estate": "BlackRock",
    "princial real estate": "Principal Asset Management",
    "pri real estate": "Principal Asset Management",
    "pgi us real estate": "Principal Asset Management",
    "pgi cit us real estate": "Principal Asset Management",
    "df a": "Dimensional Fund Advisors",
    "northern global": "Northern Trust Asset Management",
    "northern gbl": "Northern Trust Asset Management",
    "northern glob": "Northern Trust Asset Management",
    "northern trust investments": "Northern Trust Asset Management",
    "nt collective global": "Northern Trust Asset Management",
    "mfc flexshares": "Northern Trust Asset Management",
    "flexshares": "Northern Trust Asset Management",
    "state street": "State Street Investment Management",
    "real estate select sctr spdr": "State Street Investment Management",
    "russell global": "Russell Investments",
    "schwab fundamental": "Charles Schwab Investment Management",
    "third avenue": "Third Avenue Management",
    "1tarzx": "Third Avenue Management",
    "amcen": "American Century Investments",
    "amercent": "American Century Investments",
    "amer cent": "American Century Investments",
    "columbia real estate": "Columbia Threadneedle Investments",
    "columbia creyx": "Columbia Threadneedle Investments",
    "coheen steers": "Cohen & Steers",
    "davis real estate": "Davis Advisors",
    "fid real estate": "Fidelity Investments",
    "franklin real estate": "Franklin Templeton",
    "franklin templeton": "Franklin Templeton",
    "lazard": "Lazard Asset Management",
    "global x": "Global X",
    "wellington real estate": "Wellington Management",
    "westwood": "Westwood Holdings Group",
    "pacer benchmark": "Pacer Advisors",
    "bny mellon developed": "BNY Investments",
    "mellon eb us real estate": "BNY Investments",
    "bank of new york mellon eb us": "BNY Investments",
    "impax global": "Impax Asset Management",
    "clarion real estate": "Clarion Partners",
    "clarion global": "Clarion Partners",
    "clarion glbl": "Clarion Partners",
    "clarion partners": "Clarion Partners",
    "lion industrial": "Clarion Partners",
    "alliancebern": "AllianceBernstein",
    "ab global real estate": "AllianceBernstein",
    "delaware real estate": "Delaware Funds / Macquarie Asset Management",
    "delaware vip real estate": "Delaware Funds / Macquarie Asset Management",
    "neurberer berman": "Neuberger Berman",
    "nueberger ber": "Neuberger Berman",
    "meeder miller": "Meeder Asset Management",
    "manning napier": "Manning & Napier",
    "aon": "Aon",
    "mercer": "Mercer",
    "merer erisa": "Mercer",
    "willis towers watson": "Willis Towers Watson",
    "towers watson": "Willis Towers Watson",
    "wacap": "Washington Capital Management",
    "wa cap": "Washington Capital Management",
    "washington cap": "Washington Capital Management",
    "gateway real estate": "Gaw Capital Partners",
    "isq global infrastructure": "I Squared Capital",
    "north haven": "Morgan Stanley Investment Management",
    "breit": "Blackstone",
    "goldman sachs": "Goldman Sachs Asset Management",
    "jp morgan": "J.P. Morgan Asset Management",
    "jpmorgan": "J.P. Morgan Asset Management",
    "jp m organ": "J.P. Morgan Asset Management",
    "jpm": "J.P. Morgan Asset Management",
    "jpg peg": "J.P. Morgan Asset Management",
    "jpmcb": "J.P. Morgan Asset Management",
    "dra growth": "DRA Advisors",
    "antin infrastructure": "Antin Infrastructure Partners",
    "barings core property": "Barings",
    "greystar real estate": "Greystar",
    "stockbridge": "Stockbridge Capital Group",
    "townsend real estate": "The Townsend Group",
    "north bridge venture": "North Bridge Venture Partners",
    "north bridge vntre": "North Bridge Venture Partners",
    "rho ventures": "Rho Capital Partners",
    "transpose platform": "Transpose Platform",
    "sun capital partners": "Sun Capital Partners",
    "brookwood real estate": "Brookwood Financial Partners",
    "graycliff": "Graycliff Partners",
    "m d sass": "M.D. Sass",
    "highbridge": "Highbridge Capital Management",
    "lcn core income": "LCN Capital Partners",
    "lexington cap": "Lexington Partners",
    "lexington private equity": "Lexington Partners",
    "glenmede private equity": "Glenmede",
    "crow holdings": "Crow Holdings",
    "bluerock total income": "Bluerock",
    "altantic creek": "Atlantic Creek Real Estate Partners",
    "panda power generation": "Panda Power Funds",
    "normandy real estate": "Normandy Real Estate Partners",
    "infrared active real estate": "InfraRed Capital Partners",
    "europa secondary": "Europa Capital",
    "first sentier": "First Sentier Investors",
    "elliot int": "Elliott Investment Management",
    "ubs trumbull": "UBS Asset Management",
    "ubs archmore": "UBS Asset Management",
    "churchill middle market": "Churchill Asset Management",
    "churchhill middle market": "Churchill Asset Management",
    "glouston": "Glouston Capital Partners",
    "ag direct lending": "Angelo Gordon",
    "wcp real estate": "Westport Capital Partners",
    "wcp special core": "Westport Capital Partners",
    "global infrastructure ptnrs": "Global Infrastructure Partners",
    "global infrastructure prt": "Global Infrastructure Partners",
    "valic": "Corebridge Financial",
    "variable annuity life insurance": "Corebridge Financial",
    "corebridge": "Corebridge Financial",
    "empower real estate": "Empower",
    "greatwest real estate": "Empower",
    "mywayretirement": "Voya",
    "mywayret": "Voya",
    "mywayrtmt": "Voya",
    "myway retirement": "Voya",
    "voya private credit": "Voya",
    "voya senior loan": "Voya",
    "sentry life insurance": "Sentry Life Insurance Company",
    "virtus global real estate": "Virtus Investment Partners",
    "virtus opportunities trust real estate": "Virtus Investment Partners",
    "nvesco real estate": "Invesco",
    "sigular guff": "Siguler Guff",
    "star america infrastructure": "Star America Infrastructure Partners",
    "whi real estate": "WHI Real Estate Partners",
    "ara fund ii": "Ara Partners",

    # added 2026-10-07 from facets_full_values_2.txt manager-matching update
    # (78 of 80 reviewed rules agreed and implemented; see the fuller note
    # above ALT_MANAGER_ONLY_WORD_BOUNDARY_TERMS's matching addition).
    # "sweetwater private equity" and "park street capital" are omitted here
    # deliberately -- their term.title() already equals the desired display
    # name, so no override entry is needed for them.
    "sjc onshore direct lending": "Czech Asset Management",
    "dover street": "HarbourVest Partners",
    "prime property fund": "Morgan Stanley Investment Management",
    "klcp": "Kennedy Lewis Investment Management",
    "tci real estate": "TCI Fund Management",
    "strategic partners offshore real estate": "Blackstone",
    "bcp infrastructure": "Bernhard Capital Partners",
    "blue own digital infrastructure": "Blue Owl Capital",
    "berkshire fund": "Berkshire Partners",
    "metropolitan real estate": "Metropolitan Real Estate Equity Management",
    "trident viii": "Stone Point Capital",
    "pramerica real estate": "PGIM Real Estate",
    "prisa real estate": "PGIM Real Estate",
    "duration transportation infrastructure": "Duration Capital Partners",
    "wng aircraft": "WNG Capital",
    "gi data infrastructure": "GI Partners",
    "asf vii": "Ardian",
    "1788 paumanok fund a": "Aksia",
    "k3 private investors": "K1 Investment Management",
    "ac carbon cayman": "Aetos Capital",
    "ae real estate partnership": "A&E Real Estate Holdings",
    "blg turkish real estate": "BLG Capital (Turkey)",
    "italian real estate special situations ii": "GWM Asset Management",
    "wilton private equity fund": "Wilton Asset Management",
    "pgi global real estate": "Principal Asset Management",
    "drc european real estate": "DRC Savills Investment Management",
    "drc euro real estate": "DRC Savills Investment Management",
    "select manager fund iii": "GoldPoint Partners",
    "aacp japan buyout": "Asia Alternatives",
    "hsi real estate": "Hemisferio Sul Investimentos",
    "hsrep vi": "Harrison Street",
    "oak street real estate": "Oak Street Real Estate Capital",
    "crown global secondaries": "LGT Capital Partners",
    "benson elliot real estate": "PineBridge Benson Elliot",
    "bhdg systematic": "BH-DG Systematic Trading",
    "bsof parallel offshore": "Blackstone",
    "bluemountain montenvers": "BlueMountain Capital Management",
    "bpif nontaxable": "Blackstone",
    "bpif non taxable": "Blackstone",
    "amp capital global infrastructure": "AMP Capital",
    "tpg real estate ptns": "TPG",
    "fid intl real estate": "Fidelity Investments",
    "first t rust senior loan": "First Trust Advisors",
    "vangaurd real estate": "Vanguard",
    "real estate index fund admiral": "Vanguard",
    "real estate index admiral": "Vanguard",
    "real estate idx admiral": "Vanguard",
    "real estate index admr": "Vanguard",
    "real estate idx adm": "Vanguard",
    "real estate admiral": "Vanguard",
    "american strategic value realty": "American Realty Advisors",
    "graduate hotels real estate": "AJ Capital Partners",
    "pw real estate fund iii": "Aermont Capital",
    "high street real estate fund vi": "High Street Logistics Properties",
    "ara europe active real estate": "ESR Europe",
    "gaticule managed fund": "Graticule Asia Macro Advisors",
    "oakhurst real estate fund": "Oakhurst Advisors",
    "abpci direct lending": "AllianceBernstein",
    "bluebay direct lending": "BlueBay Asset Management",
    "baring india private equity": "Baring Private Equity Partners India",
    "dlj real estate": "DLJ Real Estate Capital Partners",
    "geam international private equity": "GE Asset Management",
    "mellon venture capital": "Mellon Ventures",
    "radcliffe spac opportunities": "Radcliffe Capital Management",
    "radcliffe private equity": "Radcliffe Capital Management",
    "icapital infrastructure": "iCapital",
    "guidestone global real estate": "GuideStone",
    "parametric defensive equity": "Parametric",
    "northern trust government short term": "Northern Trust Asset Management",
    "nvit real estate": "Nationwide",
    "nationwide nvit real estate": "Nationwide",
    "ecofin global reninfrastructure": "Ecofin",
    "recurrent mlp": "Recurrent Investment Advisors",
    "centre globalinfrastructure": "Centre Asset Management",
    "catalyst mlp and infrastructure": "Catalyst Funds",
    "c&h steers": "Cohen & Steers",

    # added 2026-10-07 from facets_full_values_3.txt manager-matching update
    # (21 reviewed rules; 20 agreed/implemented, 1 skipped as redundant with
    # existing "ishares"/"blackrock" coverage -- see ALT_MANAGER_ONLY_TERMS'
    # matching addition below for the skipped rule's note)
    "childrens invt fd": "TCI Fund Management",
    "nb private debt": "Neuberger Berman",
    "true north real estate": "True North Management Group",
    "lcm partner": "LCM Partners",
    "gilde buy": "Gilde Buy Out Partners",
    "fpa apartment": "FPA Multifamily",
    "sre opportunity fund": "Singerman Real Estate",
    "sroa capital": "SROA Capital",
    "srao capital": "SROA Capital",
    "access real estate sec": "TIAA/Nuveen",
    "access nuv real estate": "TIAA/Nuveen",
    "stg vii": "STG Partners",
    "ta core real estate": "TA Realty",
    "global renewable power infrastructure fund iii": "BlackRock",
    "global diversified infrastructure fund": "First Sentier Investors",
    "cpg focused access": "Central Park Group",
    "real estate index fund investor shares": "Vanguard",
    "lvip real estate": "Lincoln Financial",
    "transamerica financial life ins co": "Transamerica",
    "vy crbe": "CBRE Investment Management",
    "crbe global real estate": "CBRE Investment Management",
    "compadfa": "Dimensional Fund Advisors",

    # added 2026-10-08 from facets_full_values_4.txt round 5 review (159
    # rules: 153 added + 6 revised). R691 ("lexington capital partners"),
    # R737 ("valinor capital partners"), R746 ("alliancebernstein") skipped
    # as redundant -- already covered by the existing shorter "lexington
    # cap"/"valinor cap"/"alliancebern" entries above, same canonical. R706
    # ("onex partners") skipped -- see the "onex" rename above instead.
    # R772/R763/R776/R784/R789 originally listed multiple "|"-joined
    # alternatives in one keyword cell (a shorthand for the regex alternation
    # in their pattern column); split into individual literal terms below,
    # each sharing one canonical. Every bare/short term here was live-
    # verified against plan_alternatives_history before inclusion.
    "a m capital partners": "A&M Capital Partners",
    "abry": "Abry Partners",
    "abs capital partners": "ABS Capital Partners",
    "adage capital partners": "Adage Capital Management",
    "almanac realty": "Almanac Realty Investors",
    "aurora equity partners": "Aurora Capital Partners",
    "bertram growth capital": "Bertram Capital",
    "blocktower capital": "BlockTower Capital",
    "baupost value partners": "The Baupost Group",
    "benchmark capital partners": "Benchmark",
    "benchmark plus": "Benchmark Plus Management",
    "center rock capital": "Center Rock Capital Partners",
    "arrowstreet": "Arrowstreet Capital",
    "ejf debt opportunities": "EJF Capital",
    "helikon long short": "Helikon Investments",
    "comvest capital": "Comvest Partners",
    "comvest credit partners": "Comvest Partners",
    "cvc capital partners": "CVC Capital Partners",
    "cvc european equity partners": "CVC Capital Partners",
    "deerfield partners": "Deerfield Management",
    "denham commodity partners": "Denham Capital",
    "egerton investment partners": "Egerton Capital",
    "ecor1 capital": "EcoR1 Capital",
    "endeavour associates": "Endeavour Capital",
    "energy minerals group": "The Energy & Minerals Group",
    "formation8 partners": "Formation 8",
    "hps mezzanine partners": "HPS Investment Partners",
    "institutional venture partners": "IVP",
    "intandem capital": "InTandem Capital Partners",
    "kelso investment associates": "Kelso & Company",
    "kennedy lewis capital partners": "Kennedy Lewis Investment Management",
    "king street capital": "King Street Capital Management",
    "king street partners": "King Street Capital Management",
    "madison dearborn capital partners": "Madison Dearborn Partners",
    "metropolitan partners fund": "Metropolitan Partners Group",
    "montagu iv": "Montagu Private Equity",
    "new mountain partners": "New Mountain Capital",
    "ngp energy technology partners": "NGP Energy Technology Partners",
    "northedge capital": "NorthEdge Capital",
    "oak hill capital partners": "Oak Hill Capital",
    "oak invest partners": "Oak Investment Partners",
    "penzance dc real estate": "Penzance",
    "polaris venture partners": "Polaris Partners",
    "quadc partners": "Quad-C Management",
    "ra capital healthcare": "RA Capital Management",
    "roark capital partners": "Roark Capital Group",
    "resource capital fund": "Resource Capital Funds",
    "roundtable healthcare partners": "RoundTable Healthcare Partners",
    "sandton capital solutions": "Sandton Capital Partners",
    "sandton credit solutions": "Sandton Capital Partners",
    # Casing/name differs entirely from the term -- not a simple title-case
    # gap: "ShoreView Industries" is the manager, "Capital Partners" is just
    # this particular fund's name. See the "w capital partners" word-
    # boundary note above for the live substring-collision this created.
    "shoreview capital partners": "ShoreView Industries",
    "siris partners": "Siris Capital Group",
    "social capital prtnrshp": "Social Capital",
    "strategic value special sit": "Strategic Value Partners",
    "stellus credit vcoc": "Stellus Capital Management",
    "tcv ix": "TCV",
    "tpg partners": "TPG",
    "transom capital": "Transom Capital Group",
    "virage capital partners": "Virage Capital Management",
    "wellspring capital partners": "Wellspring Capital Management",
    "american funds": "Capital Group",
    # Naming-consistency fixes agreed before implementing (not literally
    # what facets_full_values_4.txt proposed) -- see round-5 review notes:
    # "bny mellon" would otherwise resolve via canon.json to "BNY Mellon
    # Investment Management", but the existing phrase overrides ("bny
    # mellon developed", "mellon eb us real estate", etc.) already use "BNY
    # Investments" as this dictionary's chosen display name.
    "bny mellon": "BNY Investments",
    # "black rock" (with space) would otherwise resolve via canon.json to
    # "Blackrock" (lowercase r) -- the existing no-space bare term uses
    # "blackrock": "BlackRock". Aligned to match.
    "black rock": "BlackRock",
    "duffphelps": "Duff & Phelps Investment Management",
    "gqg partners": "GQG Partners",
    "mutual of america": "Mutual of America",
    # facets_full_values_4.txt proposed "Legal & General Asset Management"
    # for R756, but that isn't a real registered entity name -- live data
    # ("LGIMA LONG DURATION GOVERNMENT CREDIT FUND", "Lgima Infra Cit") is
    # Legal & General Investment Management America. Aligned to canon.json's
    # existing simpler "Legal & General" instead of inventing a third name.
    "lgima": "Legal & General",
    "mfs investment management": "MFS Investment Management",
    # facets_full_values_4.txt proposed bare "SEI" for R758, but canon.json's
    # actual SEI entry is "SEI Investments" -- aligned to match.
    "sei vista fund": "SEI Investments",
    # Bare "mfs" -- same canonical as the existing "massachusetts financial
    # services" entry above; word-boundary protected (see
    # ALT_MANAGER_ONLY_WORD_BOUNDARY_TERMS).
    "mfs": "MFS Investment Management",
    "prinicpal": "Principal Asset Management",
    # facets_full_values_4.txt proposed "Northern Trust" for R785 (which
    # would already resolve correctly via term.title()), but the existing
    # phrase overrides ("northern trust investments", "nt collective
    # global", etc.) use the fuller "Northern Trust Asset Management" --
    # aligned for consistency.
    "northern trust": "Northern Trust Asset Management",
    "ag credit solutions": "Angelo Gordon",
    "ag csf2a": "Angelo Gordon",
    "biopharma credit investments": "Pharmakon Advisors",
    "black bay energy": "Black Bay Energy Capital",
    "dover st vii cayman": "HarbourVest Partners",
    "hipep vi cayman": "HarbourVest Partners",
    "gof ii feeder": "Glendon Capital Management",
    "gof iii feeder": "Glendon Capital Management",
    "krg capital fund iv": "KRG Capital Partners",
    "sofinnova venture partners": "Sofinnova Investments",
    # R772 ("scfvii|scfviia|scfviii|scfix") split: "scfvii" substring-covers
    # scfvii/scfviia/scfviii (all share this canonical anyway), "scfix" is
    # the one variant that doesn't contain "scfvii". Live-verified clean
    # (SCFVII/SCFVIIA/SCFVIII/SCFIX LP, no collisions).
    "scfvii": "SCF Partners",
    "scfix": "SCF Partners",
    "trident vii": "Stone Point Capital",
    "veld credit opportunities iv": "Veld Capital",
    "nmas1 private equity fund ii": "Alantra",
    # R776 split into its 3 literal alternatives.
    "peg us corporate finance": "J.P. Morgan Asset Management",
    "peg us direct corporate finance": "J.P. Morgan Asset Management",
    "peg us pooled corp fin": "J.P. Morgan Asset Management",
    "pa small company coinvestment fund ii": "Apogem Capital",
    "pinnbrook partners": "PinnBrook Capital Management",
    "cloud capital feeder on": "Cloud Capital Advisors",
    "amv partners ii": "Accuitive Medical Ventures",
    "gec partners iii": "GEC Advisors",
    "khp strategic 7": "Kline Hill Partners",
    # R784 split into its 3 literal alternatives.
    "truebridgebvp": "TrueBridge Capital Partners",
    "truebridgebain": "TrueBridge Capital Partners",
    "truebridgeredpoint": "TrueBridge Capital Partners",
    "orthogon partners sif": "Orthogon Partners Investment Management",
    # R789 split into its 3 literal alternatives.
    "private equity partners 2004": "Goldman Sachs Asset Management",
    "private equity partners 2005": "Goldman Sachs Asset Management",
    "private equity partners ix direct": "Goldman Sachs Asset Management",

    # REVISED rules from facets_full_values_4.txt (R437/R547/R549/R517/R510/
    # R430) -- despite the "REVISED" label these terms were not previously
    # in this dictionary under any name (confirmed via direct grep); treated
    # as first-time additions like everything else above.
    "hl venture capital": "Hamilton Lane",
    "usaa eagle real estate": "Affinius Capital (USAA Real Estate legacy)",
    "building for america": "American Realty Advisors",
    "sequoia china": "HongShan",
    "ahl alpha cayman": "Man Group",
    "peg venture capital": "J.P. Morgan Asset Management",
}

# Terms used ONLY for matched_manager_name resolution (_alt_manager_case_sql),
# never fed into the asset-class router's ALT_BRAND_PATTERNS -- added 2026-10-06
# from the ALT ledger missing-manager-record audit (7,152/9,097 rows, 78.6%,
# $53.55B unresolved). Each term below was verified against live
# plan_alternatives_history data (see scratchpad verify_terms queries) to
# confirm no false-positive collisions before being added. Kept out of
# ALT_BRAND_PATTERNS specifically so a bad asset_type/asset_class guess never
# gets forced onto a NEW staging row just because its manager name resolved --
# same reasoning as the existing Crestline/Viking Global/Cerberus exclusion.
ALT_MANAGER_ONLY_TERMS: List[str] = [
    "blackstone",
    "ifm",
    "audax",
    "pathway private equity",
    "tudor bvi",
    "forest investment advisors",
    "lone star",
    "ares",
    "corbin",
    "crescent",
    # ASB/Allegiance MUST precede "blackrock" -- a live collision row
    # ("ASB Allegiance Real Estate Fund-Blackrock Liquid Fds Interest-
    # Bearing Cash") contains both; ASB is the primary fund identity, the
    # BlackRock mention is just the sweep-cash sub-line. Added 2026-10-07.
    "asb",
    "allegiance real estate",
    "blackrock",
    "tiaa",
    "pgim",
    "prudential",
    "morgan stanley",
    "aqr",
    "invesco",
    "kkr",
    "alexandria real estate",
    "cohen",
    "dfa",
    "dimensional",
    "rreef",
    # c&s / c & s MUST precede "fidelity" -- see ALT_MANAGER_OVERRIDES comment.
    "c&s",
    "c & s",
    "fidelity",
    "global infrastructure part",
    "nuveen",
    "american century",
    "apollo",
    # 2026-10-22: AlpInvest -> Carlyle, Black Creek Industrial -> Ares (see
    # ALT_MANAGER_OVERRIDES).
    "alpinvest",
    "black creek industrial",
    "brookfield premier re",
    "brookfield us premier real estate",
    "brookfield real estate solutions",
    "brookfield reit",
    "brookfield",
    "carlyle",
    "cbre",
    "harbourvest",
    "hcp",
    "neuberger",
    "oaktree",
    "pimco",
    "principal",

    # --- 2026-10-07: facets_full_values.txt 551-rule candidate audit ---
    "vanguard",
    "dws",
    "prin real estate",
    "spdr",
    "t rowe price",
    "t iaa",
    "teachers insurance",
    "cref real estate",
    "college retirement equities",
    "tcp direct lending",
    "vpc asset",
    "credit suisse real estate",
    "bpea strategic healthcare",
    "ifmglobalinfrastructureuslp",
    "mfs global real estate",
    "mfs vitt",
    "duff phlp",
    "duff phil",
    "centersquare",
    "centersquarreal",
    "centersquared",
    "ironsides",
    "private equity core fund",
    "private advisors",
    "private adv small co",
    "pa small company private equity",
    "peg global private",
    "iif erisa",
    "us real estate investment fund",
    "u s real estate investment fund",
    "us real estate invt fund",
    "us real estate invest fund",
    "baron",
    "john hancock real estate",
    "jh real estate",
    "jhlic usa",
    "hancock us real estate",
    "john hancock variable insurance",
    "john hancock funds ii real estate",
    "john hancock usa real estate",
    "john hancock infrastructure",
    "john hancockinfrastructure",
    "tenzing",
    "allegience real estate",
    "mesa west",
    "iron point",
    "kps special",
    "kps",
    "hig",
    "h i g",
    "dune real estate",
    "heitman",
    "angelo gordon",
    "alinda",
    "westbrook real estate",
    "westport capital",
    "walton street",
    "walton st",
    "sequoia capital",
    "sequoia cap",
    "sequoia us",
    "sequoia use",
    "sequoia global",
    "schroder",
    "schroders",
    "sculptor",
    "sculptore",
    "sculpter",
    "tiger infrastructure",
    "stoltz",
    "rmwc",
    "orion european real estate",
    "mason wells",
    "icg",
    "first eagle direct lending",
    "fort washington",
    "gtis",
    "corten real estate",
    "capital international private equity",
    "capital intl private equity",
    "centerbridge",
    "cerberus",
    "cerebrus",
    "advent intl",
    "advent latin american",
    "andreessen horowitz",
    "aew",
    "angel oak",
    "artemis real estate",
    "wheelock street",
    "waterland private equity",
    "waterland private equityfund",
    "wp global",
    "vortus",
    "unicorn partners",
    "zouk",
    "us venture partners",
    "white oak",
    "windjammer",
    "xenon private equity",
    "yorktown energy",
    "urban american real estate",
    "valinor cap",
    "waterfall victoria",
    "unigestion",
    "union capital",
    "turn river",
    "turnbridge real estate",
    "verdane",
    "weathergage",
    "veritas capital",
    "versant venture",
    "versus capital",
    "tpg real estate partners",
    "venrock",
    "arena short duration",
    "two sigma",
    "volition capital",
    "volition vpension",
    "wynnchurch",
    "yucaipa",
    "sterling group partners",
    "tailwater",
    "strategic value ss",
    "sdc diof",
    "think investment",
    "think investments",
    "think invt",
    "seer cre",
    "sei private",
    "sei gpa",
    "sei cit",
    "scout energy",
    "seidler equity",
    "sandbrook",
    "sango capital",
    "sango pe",
    "tiff private equity",
    "senator global",
    "sentinel real estate",
    "ta associates",
    "silver creek",
    "silver creekspecial",
    "silver hill",
    "silver oak",
    "silverpeak",
    "tiger pacific",
    "singerman real estate",
    "town lane real estate",
    "sk capital",
    "skybridge",
    "slate canada",
    "slate canadian",
    "sona credit",
    "soroban",
    "southern cross latin america",
    "varde",
    "ti platform",
    "teng yue",
    "scale ventures",
    "torchlight debt",
    "stellus private credit",
    "stepstone",
    "rialto real estate",
    "accomplice fortuity",
    "adams street",
    "rockland power",
    "proa buyout",
    "riverrock european",
    "rockwood capital",
    "3i europartner",
    "prospect venture",
    "regents gate",
    "quantum energy",
    "quantum parallel",
    "ridgewood energy",
    "riverside strategic capital",
    "raith real estate",
    "raven rpm",
    "rcp direct",
    "rcp fund",
    "rcp xii",
    "rcp xiii",
    "rcp xiv",
    "rcp xv",
    "rcp xvi",
    "sun mountain private credit",
    "related real estate",
    "renaissance venture capital",
    "ridgemount equity",
    "bridge workforce",
    "riverstone global energy",
    "cross ocean",
    "boundary creek",
    "inflexion",
    "patria infrastructure",
    "patria private equity",
    "patria brazilian",
    "patriabrazilian",
    "portfolio advisors",
    "palatine real estate",
    "matrix capital",
    "monarch capital partners",
    "moorfield",
    "mountgrange",
    "msd real estate",
    "multiples private equity",
    "park st cap",
    "pemberton strategic",
    "permal private equity",
    "pinebridge",
    "locust point",
    "nch agribusiness",
    "new mountain private credit",
    "park presidio",
    "novaquest",
    "northwood real estate",
    "penn square global",
    "oakley capital",
    "pitango venture",
    "primavera spring",
    "ocp asia",
    "onyxpoint",
    "opera smallcap",
    "libremax",
    "lubertadler",
    "icon infrastructure",
    "idg china venture",
    "imm rosegold",
    "indaba capital",
    "innovatus",
    "insight venture",
    "kinterra",
    "instaragf",
    "highvista",
    "junto offshore",
    "jadian real estate",
    "hosen private equity",
    "hines",
    "hirtle callaghan",
    "lindsell train",
    "lombard odier",
    "jlc infrastructure",
    "jmi equity",
    "luxor capital",
    "m esirow",
    "m onroe capital",
    "madison international real estate",
    "mainsail",
    "madison realty",
    "entrust cap",
    "entrust capital",
    "eqt infrastructure",
    "grain infrastructure",
    "greenbriar equity",
    "grosvenor infrastructure",
    "grosvenor institutional",
    "grosvenor real estate",
    "gcmgrosvenor",
    "gcm strat invest",
    "grosvenor private credit",
    "harbert",
    "ember infrastructure",
    "capman nordic",
    "fengate infrastructure",
    "golub capital",
    "fir tree real estate",
    "firebolt ventures",
    "five points small buyout",
    "hbk",
    "fortress credit",
    "fortress lending",
    "fortress real estate opportunities",
    "foundry venture",
    "francisco beyondtrust",
    "freeman spogli",
    "eig energy",
    "graham absolute return",
    "great hill equity",
    "garda fixed income",
    "one river",
    "harrison st project",
    "hidden harbor",
    "gauge capital",
    "anacap",
    "cim infrastructure",
    "bdcm offshore",
    "broad peak",
    "blue torch",
    "darwin private equity",
    "alcion real estate",
    "consonance private equity",
    "panco strategic",
    "camber capital",
    "dsf multi family",
    "dsf multifamily",
    "berkeley partners",
    "capitala private credit",
    "capitalworks private equity",
    "clearlake opportunities",
    "climate adaptive infrastructure",
    "carmel partners",
    "castlelake",
    "coller secondaries",
    "commonfund",
    "contrarian distressed",
    "crestline",
    "cat rock",
    "cyrus opportunities",
    "blackchamber",
    "charles river partners",
    "chicago pacific founders",
    "dunedin buyout",
    "alpstone",
    "400 capital",
    "36 south kohinoor",
    "apax partners",
    "776 fund",
    "776 arete",
    "abbott capital",
    "angeles private credit",
    "abs direct equity",
    "abs opp",
    "abs directional",
    "aetos capital",
    "aua private equity",
    "asia alternatives",
    "bain capital",
    "balance point",
    "balance legal",
    "agellus",
    "agilitas",
    "axium",
    "bailard",
    "viking global",
    "american realty",
    "vgslx",
    "1vgslx",
    "massachusetts financial services",
    "duff phelps",
    "vrts dp",
    "janus henderson",
    "dw s r real estate",
    "deutsche real estate",
    "deutsche funds deutsche real estate",
    "deutsche bank real estate",
    "ishares",
    "blrk global",
    "blrk",
    "blackrck",
    "br real estate",
    "princial real estate",
    "pri real estate",
    "pgi us real estate",
    "pgi cit us real estate",
    "df a",
    "northern global",
    "northern gbl",
    "northern glob",
    "northern trust investments",
    "nt collective global",
    "mfc flexshares",
    "flexshares",
    "state street",
    "real estate select sctr spdr",
    "russell global",
    "schwab fundamental",
    "third avenue",
    "1tarzx",
    "amcen",
    "amercent",
    "amer cent",
    "columbia real estate",
    "columbia creyx",
    "coheen steers",
    "davis real estate",
    "fid real estate",
    "franklin real estate",
    "franklin templeton",
    "lazard",
    "global x",
    "wellington real estate",
    "westwood",
    "pacer benchmark",
    "bny mellon developed",
    "mellon eb us real estate",
    "bank of new york mellon eb us",
    "impax global",
    "clarion real estate",
    "clarion global",
    "clarion glbl",
    "clarion partners",
    "lion industrial",
    "alliancebern",
    "ab global real estate",
    "delaware real estate",
    "delaware vip real estate",
    "neurberer berman",
    "nueberger ber",
    "meeder miller",
    "manning napier",
    "aon",
    "mercer",
    "merer erisa",
    "willis towers watson",
    "towers watson",
    "wacap",
    "wa cap",
    "washington cap",
    "gateway real estate",
    "isq global infrastructure",
    "north haven",
    "breit",
    "goldman sachs",
    "jp morgan",
    "jpmorgan",
    "jp m organ",
    "jpm",
    "jpg peg",
    "jpmcb",
    "dra growth",
    "antin infrastructure",
    "barings core property",
    "greystar real estate",
    "stockbridge",
    "townsend real estate",
    "north bridge venture",
    "north bridge vntre",
    "rho ventures",
    "transpose platform",
    "sun capital partners",
    "brookwood real estate",
    "graycliff",
    "m d sass",
    "highbridge",
    "lcn core income",
    "lexington cap",
    "lexington private equity",
    "glenmede private equity",
    "crow holdings",
    "bluerock total income",
    "altantic creek",
    "panda power generation",
    "normandy real estate",
    "infrared active real estate",
    "europa secondary",
    "first sentier",
    "elliot int",
    "ubs trumbull",
    "ubs archmore",
    "churchill middle market",
    "churchhill middle market",
    "glouston",
    "ag direct lending",
    "wcp real estate",
    "wcp special core",
    "global infrastructure ptnrs",
    "global infrastructure prt",
    "valic",
    "variable annuity life insurance",
    "corebridge",
    "empower real estate",
    "greatwest real estate",
    "mywayretirement",
    "mywayret",
    "mywayrtmt",
    "myway retirement",
    "voya private credit",
    "voya senior loan",
    "sentry life insurance",
    "virtus global real estate",
    "virtus opportunities trust real estate",
    "nvesco real estate",
    "sigular guff",
    "star america infrastructure",
    "whi real estate",
    "ara fund ii",

    # added 2026-10-07 from facets_full_values_2.txt manager-matching update
    # (78 of 80 reviewed rules agreed and implemented; see the fuller note
    # above ALT_MANAGER_ONLY_WORD_BOUNDARY_TERMS's matching addition)
    "sjc onshore direct lending",
    "dover street",
    "prime property fund",
    "klcp",
    "tci real estate",
    "strategic partners offshore real estate",
    "bcp infrastructure",
    "blue own digital infrastructure",
    "berkshire fund",
    "metropolitan real estate",
    "sweetwater private equity",
    "trident viii",
    "pramerica real estate",
    "prisa real estate",
    "duration transportation infrastructure",
    "wng aircraft",
    "gi data infrastructure",
    "asf vii",
    "1788 paumanok fund a",
    "k3 private investors",
    "ac carbon cayman",
    "ae real estate partnership",
    "blg turkish real estate",
    "italian real estate special situations ii",
    "wilton private equity fund",
    "pgi global real estate",
    "drc european real estate",
    "drc euro real estate",
    "select manager fund iii",
    "aacp japan buyout",
    "hsi real estate",
    "hsrep vi",
    "oak street real estate",
    "crown global secondaries",
    "benson elliot real estate",
    "bhdg systematic",
    "bsof parallel offshore",
    "bluemountain montenvers",
    "bpif nontaxable",
    "bpif non taxable",
    "amp capital global infrastructure",
    "tpg real estate ptns",
    "park street capital",
    "fid intl real estate",
    "first t rust senior loan",
    "vangaurd real estate",
    "real estate index fund admiral",
    "real estate index admiral",
    "real estate idx admiral",
    "real estate index admr",
    "real estate idx adm",
    "real estate admiral",
    "american strategic value realty",
    "graduate hotels real estate",
    "pw real estate fund iii",
    "high street real estate fund vi",
    "ara europe active real estate",
    "gaticule managed fund",
    "oakhurst real estate fund",
    "abpci direct lending",
    "bluebay direct lending",
    "baring india private equity",
    "dlj real estate",
    "geam international private equity",
    "mellon venture capital",
    "radcliffe spac opportunities",
    "radcliffe private equity",
    "icapital infrastructure",
    "guidestone global real estate",
    "parametric defensive equity",
    "northern trust government short term",
    "nvit real estate",
    "nationwide nvit real estate",
    "ecofin global reninfrastructure",
    "recurrent mlp",
    "centre globalinfrastructure",
    "catalyst mlp and infrastructure",
    "c&h steers",

    # added 2026-10-07 from facets_full_values_3.txt manager-matching update
    # (21 reviewed rules; 20 agreed/implemented here. R461/R484/R497/R511
    # widened beyond the submitted pattern -- live plan_holdings_staging data
    # showed fund-number variants (III/IV/V, CO III/COPS 4, abbreviated
    # "OPP"/"OPPO" fund-name forms) that the narrower literal pattern would
    # have missed, all unambiguously the same manager. R619 ("developed real
    # estate index fund k" -> BlackRock) skipped: every live sample row
    # already contains "ishares" or "blackrock" literally and is already
    # matched by those existing bare terms, so it adds no new coverage.)
    "childrens invt fd",
    "nb private debt",
    "true north real estate",
    "lcm partner",
    "gilde buy",
    "fpa apartment",
    "sre opportunity fund",
    "sroa capital",
    "srao capital",
    "access real estate sec",
    "access nuv real estate",
    "stg vii",
    "ta core real estate",
    "global renewable power infrastructure fund iii",
    "global diversified infrastructure fund",
    "cpg focused access",
    "real estate index fund investor shares",
    "lvip real estate",
    "transamerica financial life ins co",
    "vy crbe",
    "crbe global real estate",
    "compadfa",

    # added 2026-10-08 from facets_full_values_4.txt round 5 review (159
    # rules: 153 added + 6 revised; 155 agreed, 4 skipped as redundant --
    # "lexington capital partners"/"valinor capital partners"/
    # "alliancebernstein"/"onex partners", see ALT_MANAGER_OVERRIDES notes
    # above). Every bare/short/pipe-delimited term was live-verified against
    # plan_alternatives_history before inclusion; "mfs", "lgima", and "w
    # capital partners" are word-boundary matched (see
    # ALT_MANAGER_ONLY_WORD_BOUNDARY_TERMS) rather than plain substring.
    "1315 capital",
    "a m capital partners",
    "abry",
    "abs capital partners",
    "adage capital partners",
    "almanac realty",
    "asana partners",
    "ascendent capital partners",
    "aurora equity partners",
    "arbor investments",
    "benefit street partners",
    "bertram capital",
    "bertram growth capital",
    "blocktower capital",
    "blue point capital partners",
    "balderton capital",
    "baupost value partners",
    "benchmark capital partners",
    "benchmark plus",
    "blue delta capital",
    "center rock capital",
    "arrowstreet",
    "ejf debt opportunities",
    "helikon long short",
    "chequers capital",
    "comvest capital",
    "comvest credit partners",
    "cvc capital partners",
    "cvc european equity partners",
    "court square capital partners",
    "d1 capital partners",
    "deerfield partners",
    "denham commodity partners",
    "egerton investment partners",
    "ecor1 capital",
    "elsewhere partners",
    "endeavour associates",
    "endeavour capital",
    "energy minerals group",
    "fortissimo capital",
    "foundation capital",
    "formation8 partners",
    "foundry group",
    "general catalyst",
    "hps mezzanine partners",
    "institutional venture partners",
    "intandem capital",
    "intersouth partners",
    "incus capital",
    "janchor partners",
    "kelso investment associates",
    "kennedy lewis capital partners",
    "king street capital",
    "king street partners",
    "kline hill partners",
    "kepha partners",
    "lightspeed china partners",
    "lime rock partners",
    "madison dearborn capital partners",
    "metropolitan partners fund",
    "montagu iv",
    "new enterprise associates",
    "new mountain partners",
    "ngp energy technology partners",
    "nordic capital",
    "northedge capital",
    "oak hill capital partners",
    "oak investment partners",
    "oak invest partners",
    "odyssey investment partners",
    "pathlight capital",
    "penzance dc real estate",
    "platinum equity",
    "polaris venture partners",
    "peppertree capital",
    "quadc partners",
    "ra capital healthcare",
    "redview capital",
    "ridgemont equity partners",
    "roark capital partners",
    "resource capital fund",
    "roundtable healthcare partners",
    "sandton capital solutions",
    "sandton credit solutions",
    "shoreview capital partners",
    "siris partners",
    "social capital prtnrshp",
    "spark capital",
    "strategic value special sit",
    "sylebra capital",
    "serent capital",
    "silversmith capital partners",
    "sixth street",
    "stellus credit vcoc",
    "tcv ix",
    "tenaya capital",
    "tpg partners",
    "transom capital",
    "telegraph hill partners",
    "true west capital partners",
    "vector capital",
    "vista equity partners",
    "virage capital partners",
    "w capital partners",
    "water street healthcare partners",
    "wavecrest growth partners",
    "wind point partners",
    "wellspring capital partners",
    "american funds",
    "bny mellon",
    "black rock",
    "duffphelps",
    "empower",
    "gqg partners",
    "independent franchise partners",
    "mutual of america",
    "john hancock",
    "lgima",
    "mfs investment management",
    "sei vista fund",
    "transamerica",
    "mfs",
    "prinicpal",
    "ag credit solutions",
    "ag csf2a",
    "biopharma credit investments",
    "black bay energy",
    "dover st vii cayman",
    "hipep vi cayman",
    "gof ii feeder",
    "gof iii feeder",
    "krg capital fund iv",
    "sofinnova venture partners",
    "scfvii",
    "scfix",
    "trident vii",
    "veld credit opportunities iv",
    "nmas1 private equity fund ii",
    "peg us corporate finance",
    "peg us direct corporate finance",
    "peg us pooled corp fin",
    "pa small company coinvestment fund ii",
    "old farm partners",
    "pinnbrook partners",
    "cloud capital feeder on",
    "amv partners ii",
    "gec partners iii",
    "khp strategic 7",
    "truebridgebvp",
    "truebridgebain",
    "truebridgeredpoint",
    "northern trust",
    "elevate capital",
    "orthogon partners sif",
    "private equity partners 2004",
    "private equity partners 2005",
    "private equity partners ix direct",

    # REVISED rules R437/R547/R549/R517/R510/R430 -- see ALT_MANAGER_OVERRIDES
    # note above on why these are treated as first-time additions.
    "hl venture capital",
    "usaa eagle real estate",
    "building for america",
    "sequoia china",
    "ahl alpha cayman",
    "peg venture capital",
]

# S3 location of the shared canonical-manager dictionary -- same bucket/key
# ai-cit's load_canonical_json() reads in core-data-platform, so ALT and CIT
# draw display-string casing from one literal source instead of two copies
# that can drift. Fetched lazily (first time a canon-dependent CASE is
# actually built, not at module import) and cached for the process lifetime;
# any failure (no creds, no network, missing key) degrades to the term.title()
# fallback rather than breaking the pipeline run.
_CANON_S3_BUCKET = "retirementinsights-reference"
_CANON_S3_KEY = "manager_canonical/v1/manager_canonical.json"
_canon_lookup_cache: Optional[Dict[str, str]] = None


def _load_canon_lookup() -> Dict[str, str]:
    """Fetch+flatten canon.json into {UPPERCASE token/alias/canonical: display}.
    Cached after first call; returns {} on any failure so callers fall back
    to term.title() instead of raising."""
    global _canon_lookup_cache
    if _canon_lookup_cache is not None:
        return _canon_lookup_cache

    lookup: Dict[str, str] = {}
    try:
        import json as _json

        import boto3

        region = os.environ.get("AWS_REGION", "us-east-1")
        s3 = boto3.client("s3", region_name=region)
        obj = s3.get_object(Bucket=_CANON_S3_BUCKET, Key=_CANON_S3_KEY)
        entries = _json.loads(obj["Body"].read())
        for entry in entries:
            canonical = entry.get("canonical", "")
            if not canonical:
                continue
            keys = [canonical] + entry.get("tokens", []) + entry.get("aliases", [])
            for k in keys:
                if k:
                    lookup[k.strip().upper()] = canonical
    except Exception as exc:
        logging.warning("ALT manager crosswalk: canon.json fetch failed, "
                         "falling back to term.title() for unmapped terms: %s", exc)
        lookup = {}

    _canon_lookup_cache = lookup
    return lookup


def _alt_manager_display_name(term: str) -> str:
    """Resolve one ALT_BRAND_PATTERNS term to its display manager name using
    the override -> canon.json -> term.title() order described above.
    Computed lazily (not a module-level dict) so the canon.json S3 fetch
    happens on first real use -- i.e. when a CASE expression is actually
    built for a pipeline run -- not merely on importing this module."""
    if term in ALT_MANAGER_OVERRIDES:
        return ALT_MANAGER_OVERRIDES[term]
    canon_hit = _load_canon_lookup().get(term.strip().upper())
    if canon_hit:
        return canon_hit
    return term.title()


def _alt_manager_case_sql(column: str = "raw_entity_name") -> str:
    """Build the matched_manager_name CASE, resolving each ALT_BRAND_PATTERNS
    term's display name via _alt_manager_display_name (override -> canon.json
    -> term.title()), using the same term-matching rules (word-boundary/
    override) as the brand router. ALT_MANAGER_ONLY_TERMS branches are
    appended after ALT_BRAND_PATTERNS (not mixed in) so any brand already
    covered by the router's curated list keeps resolving the same way it
    always has -- the extra terms only catch rows the curated list missed."""
    lines = ["CASE"]
    lines += _alt_brand_when_lines([
        (term, "'" + _alt_manager_display_name(term).replace("'", "''") + "'")
        for term, _asset_type, _asset_class in ALT_BRAND_PATTERNS
    ], column)
    for term in ALT_MANAGER_ONLY_TERMS:
        manager = _alt_manager_display_name(term)
        # 2026-10-22: the ALT_PARENT_BRAND_PATTERNS issuer guard gates routing
        # only; the manager-only branch labels exactly as it did before it.
        cond = _alt_brand_term_cond(term, column, use_override=term not in ALT_PARENT_BRAND_TERMS)
        val = manager.replace("'", "''")
        lines.append(f"        WHEN {cond} THEN '{val}'")
    lines.append("        ELSE NULL END")
    return "\n".join(lines)


# Legal vehicle/wrapper for the routed row -- this is what asset_type holds
# under the current taxonomy (asset_class='Alternatives' constant,
# asset_sub_class=alt category, asset_type=wrapper). Checked against real
# name-suffix coverage in the 2026-09-21 backfill: LP/LLC/offshore markers
# and the REIT/BDC/CIT/Separate Account keywords account for ~29% of rows;
# everything else defaults to 'Unknown' rather than guessing.
ALT_VEHICLE_RULES: List[Tuple[str, str]] = [
    (r"\breit\b", "REIT"),
    (r"\bbdc\b", "BDC"),
    (r"\bcit\b|collective investment trust", "CIT"),
    (r"separate account", "Separate Account"),
    (r"\bltd\b|\bplc\b|cayman|luxembourg|sicav|bermuda|ireland", "Offshore Private Fund"),
    (r"\bl\.?l\.?c\.?\b", "Private Fund - LLC"),
    (r"\bl\.?p\.?\b", "Private Fund - LP"),
]


def _alt_vehicle_case_sql(column: str = "raw_entity_name") -> str:
    """Build the asset_type (legal vehicle/wrapper) CASE from ALT_VEHICLE_RULES,
    defaulting to 'Unknown' rather than NULL -- unlike the category/manager
    CASEs, this one must never be used as a match/no-match signal since every
    routed row gets some asset_type value.

    `column` defaults to raw_entity_name; the sponsor-name fallback pass
    (2026-09-24) passes raw_sponsor_name instead, since for those rows the
    real fund name and its LP/LLC/offshore suffix lives in the sponsor
    field, not the (generic placeholder) entity name."""
    lines = ["CASE"]
    for pattern, label in ALT_VEHICLE_RULES:
        pat_sql = pattern.replace("'", "''")
        lines.append(f"        WHEN regexp_like(lower({column}), '{pat_sql}') THEN '{label}'")
    lines.append("        ELSE 'Unknown' END")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Orchestrator
# ---------------------------------------------------------------------------

def run_post_extract_validation(
    db_path: str,
    glue_db: str,
    ref_table: str,
    workgroup: str,
    s3_staging: str,
    tolerance: float,
    validated_s3: str,
    error_s3: str,
    validated_glue_db: str,
    validated_table: str,
    error_table: str,
    summary_table: str,
    summary_glue_db: str,
    manual_review_tolerance: float,
) -> Dict[str, int]:
    """Run the post-extraction validation gate and write results to Parquet.

    Decision per PDF:
      SKIP  — pdf_stem not in reference, or expected MF total is zero/null
      PASS  — abs(extracted - expected) / expected <= tolerance
      FAIL  — above threshold; writes one error record

    Returns a dict with keys "passed", "failed", "skipped".
    """
    run_ts = datetime.now(timezone.utc).isoformat()
    counts = {"passed": 0, "failed": 0, "skipped": 0}
    summary_records: List[Dict[str, object]] = []

    rows = load_final_rows(db_path)
    if not rows:
        logger.warning("No rows found in SQLite — validation skipped entirely")
        return counts

    # Bullet / tick-box glyphs off fund names BEFORE dedup / junk filter (see _GLYPH_MARKER_RE).
    _n_glyph = strip_glyph_markers(rows)
    if _n_glyph:
        logger.info("Stripped bullet/tick-box glyph markers (cidNN) from %d row name(s)", _n_glyph)

    # Data hygiene (always on): remove exact within-plan scrape-duplicates up front, so
    # both the pass/fail total below and the loaded rows exclude them. Safe -- an identical
    # holding+value twice in one plan is a double capture, never a second real position.
    rows, _n_dup = dedup_plan_rows(rows)
    if _n_dup:
        logger.info("Deduped %d exact scrape-duplicate row(s) before validation/load", _n_dup)

    # Per-plan notes (src/plan_notes.py): rows an admin's note typed keep that type through every
    # re-typing step below (marked `_note_type`, put back after each). Reports come from this run.
    from .plan_notes import note_types_from_reports, reassert_note_types
    _note_types = {}
    try:
        _note_types = note_types_from_reports(
            os.path.join(os.path.dirname(db_path), "plan_notes"),
            [str(r.get("pdf_stem", "") or "").strip() for r in rows])
    except Exception as _nexc:
        logger.warning("plan notes: reports not read, note types not protected: %s", _nexc)
    if _note_types:
        logger.info("plan notes: %d note-typed filing(s), %d row(s) re-asserted after cleanup",
                    len(_note_types), reassert_note_types(rows, _note_types))

    # Trailing-subtotal typing (FALLBACK): reverse-propagate asset type from a "Total ..." /
    # bare-type-label subtotal line to the still-untyped rows above it. Only fills rows still
    # BLANK after the section-heading + per-row-type methods. Per plan, in reading order, and
    # BEFORE junk removal (the subtotal lines get dropped there).
    _rt_by_stem: Dict[str, List[Dict]] = defaultdict(list)
    for _r in rows:
        _rt_by_stem[str(_r.get("pdf_stem", "") or "").strip()].append(_r)
    _rt_filled = 0
    for _pr in _rt_by_stem.values():
        _rt_filled += apply_trailing_subtotal_types(_pr)
    if _rt_filled:
        logger.info("Trailing-subtotal typing filled %d untyped row(s)", _rt_filled)

    # Junk filter (ALWAYS ON). Removes provable non-holdings -- grand-total by math,
    # header/label lexicon, participant loans, accounting lines, dates, bond fragments,
    # generic words. Runs PER PLAN, BEFORE the total and the load, so junk never enters
    # plan_mf_history_v3 and never inflates the pass/fail total. Dropped rows are written to
    # a CSV for visibility. junk_detect reads fund_name + plan_investment_amt, so we attach
    # those (from pick_fund_name / current_value) then strip them off survivors.
    from .junk_detect import clean_plan as _junk_clean_plan
    _by_stem: Dict[str, List[Dict]] = defaultdict(list)
    for _r in rows:
        _by_stem[str(_r.get("pdf_stem", "") or "").strip()].append(_r)
    _kept: List[Dict] = []
    _drops: List[tuple] = []
    for _stem, _prows in _by_stem.items():
        for _r in _prows:
            _r["fund_name"] = pick_fund_name(_r.get("issuer_name"), _r.get("investment_description"))
            _r["plan_investment_amt"] = parse_currency_value(_r.get("current_value"))
        _res = _junk_clean_plan(_prows)
        # Some junk rules only mean "not a mutual fund" (the 2026-09 v3 wrong-type denylist,
        # individual-stock / bare-currency rules, share-class near-dup merging). A row the FILE
        # already typed as a non-MF vehicle (bond, stock, partnership...) is a real holding:
        # staging keeps it, and the MF-only path drops it by type anyway. Shell Pension
        # (2026-10-14) lost 874 bonds / $620M to these rules, plus 6 distinct same-issuer bonds
        # merged as "near-duplicates". Untyped security names too, see _junk_restorable;
        # _mf_excluded keeps mf_reconcile's blank-row recovery from re-typing those as MFs.
        _junk, _restored = [], []
        for _r, _reason in _res["removed_junk"]:
            if _r.get("_note_type"):
                _restored.append(_r)   # an admin's note typed it: a holding, not junk
            elif _junk_restorable(_r, _reason):
                if not _is_file_typed_non_mf(_r):
                    _r["_mf_excluded"] = True
                _restored.append(_r)
            else:
                _junk.append((_r, _reason))
        _near = []
        for _r in _res.get("near_dup_removed", []):
            (_restored if _is_file_typed_non_mf(_r) or _r.get("_note_type") else _near).append(_r)
        for _r in _res["keep"] + _restored:
            _r.pop("fund_name", None)
            _r.pop("plan_investment_amt", None)
        _kept.extend(_res["keep"] + _restored)
        for _r, _reason in _junk:
            _drops.append((_stem, _r.get("fund_name", ""), _r.get("plan_investment_amt"), _reason))
        for _r in _res.get("dedup_removed", []):
            _drops.append((_stem, _r.get("fund_name", ""), _r.get("plan_investment_amt"), "exact duplicate"))
        for _r in _near:
            _drops.append((_stem, _r.get("fund_name", ""), _r.get("plan_investment_amt"), "near-duplicate (share-class variant, value match)"))
    rows = _kept
    if _drops:
        logger.info("junk filter removed %d row(s) across %d plan(s)", len(_drops), len(_by_stem))
        _write_junk_drop_log(_drops)

    reference = load_reference(glue_db, ref_table, workgroup, s3_staging,
                               ack_ids=[str(r.get("pdf_stem", "") or "") for r in rows])
    extracted_totals = compute_extracted_mf_totals(rows)

    # Group all rows by pdf_stem for efficient dispatch
    rows_by_stem: Dict[str, List[Dict]] = defaultdict(list)
    for row in rows:
        stem = str(row.get("pdf_stem", "") or "").strip()
        if stem:
            rows_by_stem[stem].append(row)

    # CIT share-class tags (ALWAYS ON, every plan, certified total or not): a row typed MF or
    # left blank whose issuer + description carries "NL Ser"/"Non-Lending"/"JPMCB" is a bank
    # collective trust. Runs before reconciliation so plans with no reference row (master
    # trusts outside plan_master, e.g. Timken 2026-10-21) still get it.
    # 2026-10-22: widened to non_mf_override_type (collective/commingled, Fidelity/Spartan
    # pools, brokerage windows, stable value/GIC, coupon+date bonds, loan rate lines, company
    # stock); each rule was spot-checked against every v3 name for real-fund false positives.
    from .asset_type_patterns import non_mf_override_type as _non_mf_type
    # 2026-12-01: a row whose own PDF line prints a mutual-fund type keeps it (src/printed_types.py).
    from .printed_types import read_printed_mf_rows
    import os as _os_pm
    try:
        _printed_mf = read_printed_mf_rows(_os_pm.path.dirname(db_path))
    except Exception as _pm_exc:
        logger.warning("printed MF rows not read, name rules apply to all MF rows: %s", _pm_exc)
        _printed_mf = set()
    _retyped: Dict[str, int] = defaultdict(int)
    _kept_printed = []
    for _r in rows:
        _t = str(_r.get("asset_type") or "").strip().lower()
        if (_t and _t not in MF_ASSET_TYPES) or _r.get("_note_type"):
            continue
        if _t and (str(_r.get("pdf_stem") or "").strip(), str(_r.get("page_number")),
                   str(_r.get("row_id"))) in _printed_mf:
            if _non_mf_type(f"{_r.get('issuer_name') or ''} {_r.get('investment_description') or ''}".strip()):
                _kept_printed.append(_r)
            continue
        _new = _non_mf_type(f"{_r.get('issuer_name') or ''} {_r.get('investment_description') or ''}".strip())
        if _new:
            _r["asset_type"] = _new
            _retyped[_new] += 1
    for _r in _kept_printed:
        logger.info("printed type kept: %s p%s %r stays %s (PDF prints it on the row; name rule not applied)",
                    _r.get("pdf_stem"), _r.get("page_number"),
                    _r.get("investment_description") or _r.get("issuer_name"), _r.get("asset_type"))
    if _retyped:
        logger.info("Non-MF name rules re-typed MF/blank rows: %s", dict(_retyped))
        extracted_totals = compute_extracted_mf_totals(rows)

    # MF RECONCILIATION (post-extraction): reconcile each plan's extracted MF total to the
    # certified amt_mutual_funds. OVER plans: cascade removals (money-market -> other non-MF ->
    # CIT-by-name -> amt_cit reconciliation); UNDER plans: recover blank rows that read as MFs.
    # Recompute totals so validation_status AND routing both reflect it. Gate off with
    # NAME_REMEDIATION=0. Stage-4 (amount-based) changes are flagged needs_review in the returned
    # change list; they are still applied here (no separate review store yet).
    import os as _os_rem
    if _os_rem.getenv("NAME_REMEDIATION", "1") != "0":
        from .mf_reconcile import reconcile_plan
        _remed = 0
        for _stem, _srows in rows_by_stem.items():
            _ref = reference.get(_stem)
            if not _ref:
                continue
            for _r in _srows:
                # reconcile on the COMBINED issuer + description so a type word in EITHER
                # column is seen (pick_fund_name would blank a bare 'Common Stock' desc).
                _r["_rem_name"] = (str(_r.get("issuer_name") or "") + " " + str(_r.get("investment_description") or "")).strip()
            _ch = reconcile_plan(
                _srows,
                certified_mf=float(_ref.get("amt_mutual_funds") or 0),
                certified_cit=float(_ref.get("amt_cit") or 0),
                tolerance=tolerance,
                name_key="_rem_name", type_key="asset_type", value_key="current_value")
            for _r in _srows:
                _r.pop("_rem_name", None)
            _remed += len(_ch)
        if _remed:
            logger.info("MF reconciliation re-typed %d row(s) across over/under-capture plans", _remed)
            extracted_totals = compute_extracted_mf_totals(rows)   # recompute with corrected types
    if _note_types and reassert_note_types(rows, _note_types):
        extracted_totals = compute_extracted_mf_totals(rows)   # reconciliation touched a note-typed row
    if _note_types:
        # Stable value rows a note typed, in staging's own name/amount form, so the stable value
        # router (src/stable_value_expanded.py) knows which staged rows are the note's.
        _sv_rows = []
        for _r in rows:
            if _r.get("_note_type") != "Stable Value Fund":
                continue
            _v = parse_currency_value(_r.get("current_value"))
            _sv_rows.append({
                "ack_id": str(_r.get("pdf_stem", "") or "").strip(),
                "raw_entity_name": _strip_trailing_value_tokens(_normalize_mf_name(
                    pick_fund_name(_r.get("issuer_name"), _r.get("investment_description")))),
                "raw_sponsor_name": str(_r.get("issuer_name", "") or "").strip(),
                "plan_investment_amt": None if _v is None or _v >= 2e10 else _v,
                "note": str(_r.get("pdf_stem", "") or "").strip(),   # the filing's report names the note
            })
        if _sv_rows:
            import json as _json
            with open(os.path.join(os.path.dirname(db_path), "plan_notes", "sv_note_rows.json"), "w") as _fh:
                _json.dump(_sv_rows, _fh)
            logger.info("plan notes: %d stable value row(s) typed by a note", len(_sv_rows))
    for _r in rows:
        _r.pop("_mf_excluded", None)
        _r.pop("_note_type", None)

    for pdf_stem in sorted(rows_by_stem):
        stem_rows = rows_by_stem[pdf_stem]

        if pdf_stem not in reference:
            logger.warning("SKIP %s: not found in reference table", pdf_stem)
            summary_records.append({
                "ack_id": pdf_stem,
                "plan_id": None,
                "extracted_amt_mutual_funds": extracted_totals.get(pdf_stem, 0.0),
                "reference_amt_mutual_funds": None,
                "difference_amt": None,
                "difference_pct": None,
                "validation_status": "SKIP",
                "gap_reason": "REFERENCE_NOT_FOUND",
                "run_ts": run_ts,
            })
            counts["skipped"] += 1
            continue

        ref_entry = reference[pdf_stem]
        expected = float(ref_entry["amt_mutual_funds"])
        plan_id = str(ref_entry.get("plan_id", "") or "").strip()
        if expected <= 0:
            logger.warning("SKIP %s: reference amt_mutual_funds is zero/null", pdf_stem)
            summary_records.append({
                "ack_id": pdf_stem,
                "plan_id": plan_id,
                "extracted_amt_mutual_funds": extracted_totals.get(pdf_stem, 0.0),
                "reference_amt_mutual_funds": expected,
                "difference_amt": None,
                "difference_pct": None,
                "validation_status": "SKIP",
                "gap_reason": "REFERENCE_ZERO_OR_NULL",
                "run_ts": run_ts,
            })
            counts["skipped"] += 1
            continue

        extracted = extracted_totals.get(pdf_stem, 0.0)
        bad_reference_override = (pdf_stem, plan_id) in BAD_REFERENCE_COMPARISON_OVERRIDES
        if bad_reference_override:
            passes, pct_diff = True, 0.0
            logger.warning(
                "PASS %s via bad-reference override for plan_id=%s: extracted=%.0f reference=%.0f",
                pdf_stem, plan_id, extracted, expected,
            )
        else:
            passes, pct_diff = validate_pdf(extracted, expected, tolerance)

        difference_amt = extracted - expected
        summary_records.append({
            "ack_id": pdf_stem,
            "plan_id": plan_id,
            "extracted_amt_mutual_funds": extracted,
            "reference_amt_mutual_funds": expected,
            "difference_amt": difference_amt,
            "difference_pct": pct_diff,
            "validation_status": "MANUAL_REVIEW" if pct_diff > manual_review_tolerance else ("PASS" if passes else "FAIL"),
            "gap_reason": "MF_TOTAL_GT_10_PCT_OFF" if pct_diff > manual_review_tolerance else "WITHIN_10_PCT",
            "run_ts": run_ts,
        })

        if passes:
            counts["passed"] += 1
        else:
            counts["failed"] += 1

    if summary_records:
        summary_df = pd.DataFrame(summary_records, columns=[
            "ack_id",
            "plan_id",
            "extracted_amt_mutual_funds",
            "reference_amt_mutual_funds",
            "difference_amt",
            "difference_pct",
            "validation_status",
            "gap_reason",
            "run_ts",
        ])
        write_validation_summary_via_athena(summary_df, summary_glue_db, summary_table)

    # LOAD-ALL. Default path (no staging configured) is UNCHANGED: build MF-only rows and write
    # them to validated_table. If HOLDINGS_STAGING_TABLE is set, write ALL vehicle types (tagged
    # with the file-derived asset_type) to staging, then route only the MF-typed rows into
    # validated_table -- so plan_mf_history_v3 stays MF-only and CITs/etc. remain in staging.
    import os as _os
    staging_table = _os.getenv("HOLDINGS_STAGING_TABLE", "").strip()
    status_by_ack = {r["ack_id"]: r["validation_status"] for r in summary_records}
    all_rows = []
    for _stem, _srows in rows_by_stem.items():
        _st = status_by_ack.get(_stem) or "UNVALIDATED"
        if _st == "SKIP":
            _st = "UNVALIDATED"
        _df = build_mf_rows_df(_srows, validation_status=_st, mf_only=(not staging_table))
        if not _df.empty:
            all_rows.append(_df)
    if all_rows:
        combined = pd.concat(all_rows, ignore_index=True)
        if staging_table:
            _holds = _regression_holds(validated_glue_db, staging_table, validated_table,
                                       combined, reference, tolerance)
            if _holds:
                combined = combined[~combined["ack_id"].isin(set(_holds))].reset_index(drop=True)
        if staging_table and combined.empty:
            logger.warning("every filing in this run was held by the regression guard; nothing written")
        elif staging_table:
            write_iceberg_via_athena(combined, validated_glue_db, staging_table, include_asset_type=True)
            _route_mf_from_staging(validated_glue_db, staging_table, validated_table,
                                   combined["ack_id"].dropna().unique().tolist())
            alt_table = _os.getenv("ALTERNATIVES_TABLE", "").strip()
            if alt_table:
                alt_ack_ids = combined["ack_id"].dropna().unique().tolist()
                defer_file = _os.getenv("ALT_ROUTE_DEFER_FILE", "").strip()
                if defer_file:
                    # Chunk runner (src/batch_chunks.py) routes the whole chunk's filings at chunk
                    # end instead: the router query takes ~4 min to plan no matter how few filings
                    # it covers, and every batch paid that under the shared write lock (2026-11-05).
                    # Written under that lock, so parallel batches never interleave lines.
                    with open(defer_file, "a") as fh:
                        fh.write("".join(f"{a}\n" for a in alt_ack_ids))
                    logger.info("[ALT DEFERRED] %d filings queued in %s for chunk-end routing",
                                len(alt_ack_ids), defer_file)
                else:
                    route_alternatives_with_managers(validated_glue_db, staging_table, alt_table, alt_ack_ids)
        else:
            write_iceberg_via_athena(combined, validated_glue_db, validated_table)

    logger.info("Validation complete - passed=%d failed=%d skipped=%d",
                counts["passed"], counts["failed"], counts["skipped"])
    return counts



def route_alternatives_with_managers(glue_db: str, staging_table: str, alt_table: str, ack_ids: list) -> None:
    """Route ack_ids' staging rows into the alternatives table, then fill managers (LLM cache + fuzzy)."""
    import os as _os
    _route_alternatives_from_staging(glue_db, staging_table, alt_table, ack_ids)
    if _os.getenv("ALT_MANAGER_LLM", "1") != "0":
        try:
            from .alt_manager_llm import fill_managers
            fill_managers(glue_db, alt_table, ack_ids)
        except Exception:  # manager fill is best-effort; routing already succeeded
            logger.exception("alt manager LLM fill failed for %d acks", len(ack_ids))
    try:  # spelling-variant / brand-name managers the exact alias join missed
        from .alt_manager_fuzzy import fill as fill_fuzzy_managers
        fill_fuzzy_managers(glue_db, alt_table, ack_ids)
    except Exception:  # labelling only; routing already succeeded
        logger.exception("alt fuzzy manager fill failed for %d acks", len(ack_ids))


def load_final_rows(db_path: str):
    import csv as _csv, os
    csv_path = os.path.join(os.path.dirname(db_path), "investments_clean.csv")
    if not os.path.exists(csv_path):
        logger.warning("CSV not found, falling back to SQLite")
        con = sqlite3.connect(db_path)
        con.row_factory = sqlite3.Row
        try:
            rows = [dict(r) for r in con.execute("SELECT * FROM investments").fetchall()]
        finally:
            con.close()
        return rows
    with open(csv_path, newline="", encoding="utf-8") as f:
        rows = list(_csv.DictReader(f))
    logger.info("Loaded %d rows from CSV %s", len(rows), csv_path)
    return rows
