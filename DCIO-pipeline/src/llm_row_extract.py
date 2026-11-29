"""Full-row LLM extraction path: skip Camelot/text-regex row parsing entirely and
ask the LLM to read a Schedule H, Line 4i page's raw text and return structured
investment rows directly.

This is a SEPARATE path from the existing `use_llm` flag in text_extract.py,
which only uses the LLM to normalize Camelot's column HEADERS -- the row values
there still come from Camelot's parsed cells or the text-regex parser. Here the
LLM produces the row values themselves, for plans where per-filer parser bugs
(column misalignment, garbled text, missing section headings, non-standard
layouts) make the normal extraction path too slow to fix one plan at a time.

Returns data in the exact same shape as `extract_tables_and_map()` -- a list of
per-page dicts with `pdf`, `pdf_stem`, `page_number`, `mapped_rows`, `ocr_cells`,
`normalized_path` -- so it drops into run_pipeline.py in place of the normal
extraction call and the rest of the pipeline (dedup, cleanup, validation, load)
runs unmodified.
"""
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor

import pdfplumber

from .asset_type_patterns import detect_asset_type, detect_asset_type_strict
from .llm_provider import call_llm_json

_MAX_WORKERS = int(os.environ.get("LLM_ROW_EXTRACT_MAX_WORKERS", "6"))
_MAX_ATTEMPTS = 3
_RETRY_BACKOFF_SEC = [3, 8]

_SCHEMA_FIELDS = [
    "issuer_name", "investment_description", "asset_type", "asset_type_source",
    "par_value", "cost", "current_value", "units_or_shares",
]

_KNOWN_ASSET_TYPES = [
    "Mutual Fund", "Common/Collective Trust Fund", "Money Market Fund",
    "Stable Value Fund", "Separate Account", "Group Annuity Contract",
    "Variable Annuity Contract", "Self-Directed Brokerage Account",
    "Insurance General Account", "Commingled Fund", "Separately Managed Account",
    "Short-Term Investment Fund", "Employer Stock", "Preferred Stock", "Common Stock",
    "103-12 Investment Entity", "Partnership Interest", "Joint Venture", "Real Estate",
    "Hedge Fund", "Bond", "Derivative", "Participant Loan", "ETF", "Currency", "Cash",
]

_KNOWN_ASSET_TYPE_SOURCES = ["row", "heading", "total", "inferred", "none"]

_PROMPT_INSTRUCTIONS = (
    "You are reading one page of a Form 5500 Schedule H, Line 4i "
    "\"Schedule of Assets (Held at End of Year)\" from a retirement plan's "
    "annual filing. Extract every individual investment holding row as a JSON "
    "array. For each row return an object with these fields: "
    "issuer_name (the base sponsoring organization only, e.g. 'Vanguard', "
    "'Fidelity', 'PIMCO' -- NOT the full fund name), "
    "investment_description (the COMPLETE fund/security name and any share "
    "class or type label as printed, verbatim, word for word -- if the "
    "printed text has a form like 'Vanguard Inflation-Protected Securities "
    "Fund: Inv Shares Mutual Funds', investment_description must be the "
    "ENTIRE string 'Inflation-Protected Securities Fund: Inv Shares Mutual "
    "Funds', not just the trailing share-class words. Never drop or "
    "summarize any words from the middle of the printed name), "
    "asset_type (classify using ONLY one of these labels: " +
    ", ".join(_KNOWN_ASSET_TYPES) + " -- otherwise empty string, do not "
    "invent a label outside this list). This page's rows are often grouped "
    "under a SECTION HEADING (e.g. a line reading 'Registered Investment "
    "Company', 'Common/Collective Trust', 'Separate Account') that applies "
    "to every row printed below it, up to the next heading or the end of "
    "the page -- 'Registered Investment Company' means Mutual Fund. Rows "
    "may also be followed by a SUBTOTAL/TOTAL line (e.g. 'Total - "
    "Registered Investment Companies  $12,345') that retroactively labels "
    "every row above it back to the prior heading or subtotal. Use these "
    "rules, in priority order, for every row: "
    "(1) if the row's own printed text names its type explicitly, use that; "
    "(2) otherwise, if a section heading above the row (before the next "
    "heading/subtotal) names a type, use that; "
    "(3) otherwise, if a subtotal/total line below the row (before the next "
    "heading) names a type, use that; "
    "(4) otherwise, if you can confidently infer the type from general "
    "knowledge of the named fund/manager (e.g. a well-known mutual fund "
    "family's share class), use that; "
    "(5) otherwise, empty string -- never guess at random. "
    "asset_type_source (which rule above produced asset_type: 'row', "
    "'heading', 'total', 'inferred', or 'none' if asset_type is empty), "
    "section_heading (copy the EXACT, VERBATIM text of the section heading "
    "line that applies to this row, per rule (2) above -- the nearest heading "
    "line above the row, before any other heading/subtotal -- or empty string "
    "if no such heading exists. Just copy the printed text, do not interpret "
    "or classify it), "
    "printed_type (copy the EXACT, VERBATIM investment-type wording printed ON "
    "THIS ROW outside the fund's own name -- usually a separate description or "
    "type column, e.g. 'COLLECTIVE INVESTMENT TRUST', 'Mutual Fund', "
    "'Common/Collective Trust', 'Pooled Separate Account', 'Company Stock Fund' "
    "-- or empty string if the row prints no such wording. Never copy the "
    "fund's name itself here, and do not interpret or classify it), "
    "current_value (the row's current/fair value EXACTLY as printed on the "
    "page, digits only, no $ sign or commas, as a plain number -- copy the "
    "printed figure verbatim, do NOT multiply or rescale it yourself even if "
    "you determine the page is denominated in thousands; scaling is applied "
    "separately, see scale_multiplier below), "
    "units_or_shares (share/unit count if printed, else empty string), "
    "par_value (if printed, else empty string), "
    "cost (historical cost if printed, else empty string). "
    "Do NOT include subtotal rows, section-heading-only rows (e.g. a line that "
    "just says \"Mutual Funds:\"), grand-total rows, or blank/filler rows -- "
    "use their text only to classify the holding rows as described above. "
    "Separately, check whether this page states that dollar amounts are "
    "expressed in a scaled unit -- look for explicit language anywhere on the "
    "page (a schedule title, column header, or footnote) such as '(Expressed "
    "in U.S. dollars in thousands)', '(in thousands)', '($000s)', or similar. "
    "Only rely on such explicit wording, never infer scale from how large or "
    "small the printed numbers look. Report this as scale_multiplier: 1000 if "
    "such wording is present, otherwise 1. "
    "Return ONLY a single JSON OBJECT (not an array) with exactly two "
    "top-level fields: scale_multiplier (1 or 1000, as described above) and "
    "rows (the JSON array of row objects described above). If the page has no "
    "real holding rows, return {\"scale_multiplier\": 1, \"rows\": []}. "
    "Return ONLY the JSON object, no other text."
)


def _space_share(text: str) -> float:
    s = (text or "").replace("\n", "")
    return s.count(" ") / max(len(s), 1)


# (2026-11-28) Squashed text layer (RWJBarnabas 403(b)): word gaps on the page are narrower than
# pdfplumber's default x_tolerance=3, so "American Funds Target date 2035 R6" reads as
# "AmericanFundsTargetdate2035R6" and the model splits it into issuer "AmericanFunds". Normal
# pages read identically at x_tolerance=1 (measured: CNA, GE, Brookfield, Exeter, UL); RWJ's
# schedule pages go 0.04 -> 0.15 space share. Re-read only when the default text is
# space-starved AND the tighter read restores a clear margin of spaces.
_SQUASHED_SPACE_SHARE = 0.10
_SQUASHED_MIN_GAIN = 0.03


def _get_page_text(pdf_path: str, page_num: int) -> str:
    with pdfplumber.open(pdf_path) as pdf:
        if page_num < 1 or page_num > len(pdf.pages):
            return ""
        page = pdf.pages[page_num - 1]
        text = page.extract_text() or ""
        if text.strip() and _space_share(text) < _SQUASHED_SPACE_SHARE:
            tight = page.extract_text(x_tolerance=1) or ""
            if _space_share(tight) - _space_share(text) >= _SQUASHED_MIN_GAIN:
                print(f"    [llm_row_extract] page {page_num}: squashed text layer "
                      f"({_space_share(text):.2f} spaces) -> re-read at x_tolerance=1 "
                      f"({_space_share(tight):.2f})")
                return tight
        return text


# (2026-11-28) A printed section heading wins over the model's own guess (GE HealthCare RSP:
# Goldman Sachs Trust Co "Term Fund 2025-2028" printed under "Synthetic guaranteed investment
# contracts:" were labelled Mutual Fund from general knowledge). The deterministic heading
# backfill below only ever filled a BLANK type, so the heading never got a say. Here each
# value-less line that IS a type label (detect_asset_type_strict) opens a section; label-less
# lines such as the wrapper issuer "Massachusetts Mutual Life Insurance Company:" leave it open.
# Rows are placed by their printed value. Only a non-MF heading overrides, and never a type the
# row prints itself -- same downgrade-only stance as section_typing.py.
_MF_HEADING_TYPES = frozenset({"Mutual Fund", "Money Market Fund", "ETF", "Mutual Fund/Collective Trust"})
_LINE_TRAILING_NUM = re.compile(r"(\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?\s*\)?\s*$")


def _page_sections(page_text: str) -> list:
    """[(printed value digits, heading type)] for each value line, in page order."""
    out, current = [], ""
    for line in (page_text or "").splitlines():
        s = line.strip()
        if not s:
            continue
        m = _LINE_TRAILING_NUM.search(s)
        if m and re.search(r"\d{2,}", m.group(1)):
            out.append((m.group(1).replace(",", ""), current))
            continue
        label = detect_asset_type_strict(re.sub(r"^\W+|\W+$", "", s))
        if label:
            current = label
    return out


def _apply_page_headings(mapped_rows: list, raw_values: list, page_text: str, page_num: int) -> int:
    sections = _page_sections(page_text)
    changed = 0
    for row, raw in zip(mapped_rows, raw_values):
        if row.get("asset_type_source") == "row":
            continue                                   # printed on the row itself: keep
        if row.get("asset_type") not in _MF_HEADING_TYPES:
            continue                                   # only an MF over-count is corrected here
        digits = re.sub(r"[^0-9.]", "", str(raw or "")).split(".")[0]
        hits = {t for v, t in sections if v == digits} if digits else set()
        if len(hits) != 1:
            continue                                   # unplaced or ambiguous: keep
        heading = hits.pop()
        if not heading or heading in _MF_HEADING_TYPES or heading not in _KNOWN_ASSET_TYPES:
            continue
        if row.get("asset_type") != heading:
            print(f"    [llm_row_extract] page {page_num}: {row.get('investment_description')!r} "
                  f"under heading -> {heading!r} (model said {row.get('asset_type')!r})")
            row["asset_type"], row["asset_type_source"] = heading, "heading"
            changed += 1
    return changed


def _parse_llm_response(raw_text: str) -> tuple:
    """Returns (scale_multiplier, rows). Accepts the new {"scale_multiplier":
    ..., "rows": [...]} object shape; falls back to treating a bare JSON array
    as rows with scale_multiplier=1 for backward compatibility.
    """
    text = raw_text.strip()
    text = re.sub(r"^```(?:json)?\s*", "", text)
    text = re.sub(r"\s*```$", "", text)
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        match = re.search(r"[\[{].*[\]}]", text, re.DOTALL)
        if not match:
            return 1, []
        try:
            data = json.loads(match.group(0))
        except json.JSONDecodeError:
            return 1, []

    if isinstance(data, list):
        return 1, [r for r in data if isinstance(r, dict)]
    if isinstance(data, dict):
        rows = data.get("rows", [])
        rows = [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []
        try:
            scale = float(data.get("scale_multiplier", 1))
        except (TypeError, ValueError):
            scale = 1
        return (scale if scale in (1, 1000) else 1), rows
    return 1, []


def _apply_scale(row: dict, scale_multiplier: float) -> None:
    """Multiplies current_value by scale_multiplier in place. Only touches
    current_value -- not par_value/units_or_shares, which sometimes hold raw
    share counts rather than dollars and would be corrupted by scaling.
    """
    if scale_multiplier == 1:
        return
    raw = row.get("current_value", "")
    if not raw:
        return
    cleaned = raw.replace(",", "").replace("$", "").strip()
    try:
        num = float(cleaned)
    except ValueError:
        return
    scaled = num * scale_multiplier
    row["current_value"] = str(int(scaled)) if scaled.is_integer() else str(scaled)


def _apply_printed_type(row: dict, llm_row: dict, page_num: int, row_idx: int, tag: str) -> None:
    """(2026-11-27) The type the PDF prints on the row wins over the model's own label.

    The prompt's rule (1) "use the row's printed type" was only an instruction: the model returns
    just its final label, and the deterministic backfill below ran only when that label was blank.
    Amazon 401(k)'s scanned schedule prints "COLLECTIVE INVESTMENT TRUST" beside Vanguard Target
    2020-2070 / Inst 500 Index Trust, yet the model fell back to general knowledge and said Mutual
    Fund for 19 of 24 rows. Now the model copies that wording (printed_type) and our own detector
    classifies it; the model's label is kept only when the row prints no recognisable type.
    """
    printed = str(llm_row.get("printed_type") or "").strip()
    detected = detect_asset_type(printed) if printed else ""
    if not detected or detected not in _KNOWN_ASSET_TYPES:
        return
    if row["asset_type"] and row["asset_type"] != detected:
        print(f"    [{tag}] page {page_num} row {row_idx}: printed type {printed!r} -> "
              f"{detected!r} (model said {row['asset_type']!r})")
    row["asset_type"] = detected
    row["asset_type_source"] = "row"


def _process_page(pdf_path: str, pdf_stem: str, page_num: int, provider: str, model: str,
                  plan_instructions: str = "") -> dict:
    empty = {
        "pdf": pdf_path, "pdf_stem": pdf_stem, "page_number": page_num,
        "mapped_rows": [], "ocr_cells": [], "normalized_path": pdf_path,
    }

    page_text = _get_page_text(pdf_path, page_num)
    if not page_text.strip():
        return empty

    instructions = f"{_PROMPT_INSTRUCTIONS} {plan_instructions}" if plan_instructions else _PROMPT_INSTRUCTIONS
    prompt = {"instructions": instructions, "page_text": page_text}
    raw = None
    last_exc = None
    for attempt in range(_MAX_ATTEMPTS):
        try:
            raw = call_llm_json(prompt, provider=provider, model=model)
            break
        except Exception as exc:
            last_exc = exc
            if attempt < _MAX_ATTEMPTS - 1:
                wait_sec = _RETRY_BACKOFF_SEC[attempt]
                print(f"    [llm_row_extract] page {page_num}: attempt {attempt + 1} failed "
                      f"({exc}), retrying in {wait_sec}s...")
                time.sleep(wait_sec)
    if raw is None:
        print(f"    [llm_row_extract] page {page_num}: LLM call failed after "
              f"{_MAX_ATTEMPTS} attempts: {last_exc}")
        return empty

    scale_multiplier, llm_rows = _parse_llm_response(raw)
    mapped_rows = []
    raw_values = []
    row_headings = {}
    for row_idx, llm_row in enumerate(llm_rows, start=1):
        row = {f: "" for f in _SCHEMA_FIELDS}
        for field in _SCHEMA_FIELDS:
            val = llm_row.get(field, "")
            row[field] = "" if val is None else str(val).strip()
        raw_values.append(row["current_value"])
        _apply_scale(row, scale_multiplier)
        _apply_printed_type(row, llm_row, page_num, row_idx, "llm_row_extract")

        if not row["asset_type"]:
            # Deterministic backfill: don't trust the LLM to apply the heading
            # -> type inheritance rule itself (observed failing silently on
            # most rows under a shared heading, e.g. J&J entity 1 p.225,
            # 2026-10-02). Instead have it just copy the heading text
            # (section_heading, not part of _SCHEMA_FIELDS) and run it through
            # the same regex table enhance_asset_types.py/text_extract.py
            # already rely on elsewhere in the pipeline.
            section_heading = str(llm_row.get("section_heading") or "").strip()
            detected = detect_asset_type(section_heading) if section_heading else ""
            if not detected:
                detected = detect_asset_type(f"{row['investment_description']} {row['issuer_name']}")
            if detected and detected in _KNOWN_ASSET_TYPES:
                row["asset_type"] = detected
                row["asset_type_source"] = "heading" if section_heading else "row"

        if row["asset_type"] and row["asset_type"] not in _KNOWN_ASSET_TYPES:
            # Log instead of silently discarding -- a near-miss label (wrong
            # case, a synonym) is a prompt/model issue worth seeing, not a
            # value to lose without a trace.
            print(f"    [llm_row_extract] page {page_num} row {row_idx}: "
                  f"dropping out-of-vocabulary asset_type {row['asset_type']!r}")
            row["asset_type"] = ""
            row["asset_type_source"] = "none"
        elif row["asset_type_source"] not in _KNOWN_ASSET_TYPE_SOURCES:
            row["asset_type_source"] = "inferred" if row["asset_type"] else "none"
        row["page_number"] = page_num
        row["row_id"] = row_idx
        row_headings[row_idx] = str(llm_row.get("section_heading") or "").strip()
        mapped_rows.append(row)
    _apply_page_headings(mapped_rows, raw_values, page_text, page_num)

    scale_note = f", scale_multiplier={scale_multiplier:g}" if scale_multiplier != 1 else ""
    print(f"    [llm_row_extract] page {page_num}: {len(mapped_rows)} row(s) via {provider}/{model}{scale_note}")
    return {
        "pdf": pdf_path, "pdf_stem": pdf_stem, "page_number": page_num,
        "mapped_rows": mapped_rows, "ocr_cells": [], "normalized_path": pdf_path,
        # Page-level, so they never reach row-level writers: the heading each row sat under and
        # the scale the page was read at, for per-plan note rules (src/plan_notes.py).
        "row_headings": row_headings, "scale_multiplier": scale_multiplier,
    }


def extract_investments_via_llm(
    pdf_path: str,
    page_nums: list,
    provider: str = "gemini",
    model: str = "gemini-2.5-flash",
    plan_instructions: str = "",
) -> list:
    """Returns a page_data list matching extract_tables_and_map()'s contract.

    plan_instructions: a per-plan note's advice (src/plan_notes.py), appended to the prompt.

    Pages are sent to the LLM concurrently (each page is an independent prompt/
    response, no shared state) since a page-by-page sequential loop made even a
    3-PDF smoke test run past a 30-minute SSM command timeout -- each call is a
    real network round trip, and a multi-page schedule has many of them.
    """
    pdf_stem = pdf_path.split("/")[-1].rsplit(".", 1)[0].replace("\\", "/").split("/")[-1]

    if len(page_nums) <= 1:
        pages = [_process_page(pdf_path, pdf_stem, p, provider, model, plan_instructions) for p in page_nums]
    else:
        with ThreadPoolExecutor(max_workers=min(_MAX_WORKERS, len(page_nums))) as pool:
            futures = {
                pool.submit(_process_page, pdf_path, pdf_stem, p, provider, model, plan_instructions): p
                for p in page_nums
            }
            by_page = {futures[fut]: fut.result() for fut in futures}
        pages = [by_page[p] for p in page_nums]
        _inherit_continuation_scale(pdf_path, pages)
    try:
        _apply_statement_headings(pdf_path, pages)
    except Exception as e:                              # a typing aid must never fail the read
        print(f"    [llm_row_extract] statement-heading typing skipped: {e}")
    return pages


# (2026-11-29) Paychex 401(k): the Schedule H line 4i (p14) is one flat alphabetical list with no
# type column and no headings, so the model left the mutual funds blank and none loaded. The
# Statements of Net Assets (p6) of the same PDF lists every fund again, by name and value, under
# printed headings ("Mutual funds", "Collective investment trusts"). A row still blank after every
# page-level rule takes the heading its fund sits under on a statements page -- only when name AND
# value match one statements line, and only for a heading that is a known type label. Never
# overrides a type the row already has; compares pages of the same document only.
_STMT_NUMBER = re.compile(r"\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d{5,}(?:\.\d+)?")
_STMT_TITLE = re.compile(r"statements?\s*of\s*net\s*assets\s*available", re.I)
_TOTAL_LINE = re.compile(r"^\W*total\b", re.I)
_STMT_MAX_PAGES = 40   # statements sit near the front; master-trust filings run to hundreds of pages
_NAME_STOP = frozenset({"fund", "funds", "class", "the", "inc", "llc", "co", "and", "of", "trust",
                        "shares", "share", "portfolio", "index"})


def _name_tokens(text: str) -> set:
    return {t for t in re.findall(r"[a-z0-9]+", (text or "").lower()) if t not in _NAME_STOP and len(t) > 1}


def _statement_entries(text: str) -> list:
    """[(name tokens, first printed value, heading type)] for each fund line under a type heading.

    The first number is the current year (statements print current year, then prior year). A
    value-less line that is not a type label ('Annuity funds', 'Investments:') closes the section,
    as does a 'Total ...' line, so no row inherits a heading it does not sit under."""
    out, current = [], ""
    for line in (text or "").splitlines():
        s = line.strip()
        if not s:
            continue
        nums = _STMT_NUMBER.findall(s)
        if _TOTAL_LINE.match(s):
            current = ""
            continue
        if not nums:
            current = detect_asset_type_strict(re.sub(r"^\W+|\W+$", "", s)) or ""
            continue
        if current:
            name = s[:s.find(nums[0])]
            out.append((_name_tokens(name), float(nums[0].replace(",", "")), current))
    return out


def _apply_statement_headings(pdf_path: str, pages: list) -> int:
    rows = [r for p in pages for r in (p.get("mapped_rows") or []) if not r.get("asset_type")]
    if not rows:
        return 0
    from .text_extract import _page_values_are_in_millions, _page_values_are_in_thousands
    read_pages = {p.get("page_number") for p in pages}
    entries = []
    with pdfplumber.open(pdf_path) as pdf:
        for i, page in enumerate(pdf.pages[:_STMT_MAX_PAGES], start=1):
            if i in read_pages:
                continue
            text = page.extract_text() or ""
            if not _STMT_TITLE.search(text[:600]):
                continue
            scale = 1e6 if _page_values_are_in_millions(text) else 1000 if _page_values_are_in_thousands(text) else 1
            entries += [(toks, v * scale, scale, t, i) for toks, v, t in _statement_entries(text)]
    if not entries:
        return 0
    typed = 0
    for row in rows:
        try:
            value = float(str(row.get("current_value") or "").replace(",", ""))
        except ValueError:
            continue
        row_toks = _name_tokens(f"{row.get('issuer_name', '')} {row.get('investment_description', '')}")
        hits = set()
        for toks, v, scale, t, pg in entries:
            if abs(value - v) > scale / 2 + 1 or not toks:
                continue
            common = toks & row_toks
            if len(common) >= min(2, len(toks)) and len(common) * 2 >= len(toks):
                hits.add((t, pg))
        types = {t for t, _ in hits}
        if len(types) != 1:
            continue                                   # unplaced or ambiguous: stays blank
        t = types.pop()
        if t not in _KNOWN_ASSET_TYPES:
            continue
        row["asset_type"], row["asset_type_source"] = t, "heading"
        typed += 1
        print(f"    [llm_row_extract] {row.get('investment_description')!r}: blank type -> {t!r} "
              f"(listed under that heading on statements page {min(pg for _, pg in hits)})")
    return typed


# (2026-11-28) CNA 401(k) prints "(In thousands)" once, on p15, the first of a seven-page schedule.
# Pages 16-21 repeat the column header but no label, so each page read alone came back x1 and the
# mutual funds on p21 (Vanguard Intl Growth 92,297; PIMCO All Asset 13,806) loaded at 1/1000.
# A page inherits the scale of the page immediately before it when it is a continuation: it
# prints no schedule title and no scale label of its own. Pages are read concurrently, so this
# runs once all of them are back.
_SCHEDULE_TITLE = re.compile(r"schedule\s*h|line\s*4\s*i|schedule\s*of\s*assets|statements?\s*of\s*net", re.I)


def _inherit_continuation_scale(pdf_path: str, pages: list) -> int:
    from .text_extract import _page_values_are_in_millions, _page_values_are_in_thousands
    inherited = 0
    by_num = {p.get("page_number"): p for p in pages}
    for p in sorted(pages, key=lambda e: e.get("page_number") or 0):
        prev = by_num.get((p.get("page_number") or 0) - 1)
        if not prev or (prev.get("scale_multiplier") or 1) != 1000 or (p.get("scale_multiplier") or 1) != 1:
            continue
        if not p.get("mapped_rows"):
            continue
        text = _get_page_text(pdf_path, p["page_number"])
        if _SCHEDULE_TITLE.search(text) or _page_values_are_in_thousands(text) or _page_values_are_in_millions(text):
            continue                                   # a page with its own title/label speaks for itself
        for row in p["mapped_rows"]:
            _apply_scale(row, 1000)
        p["scale_multiplier"] = 1000
        inherited += 1
        print(f"    [llm_row_extract] page {p['page_number']}: continuation of page "
              f"{prev['page_number']} (in thousands), no title or label of its own -> "
              f"{len(p['mapped_rows'])} row(s) x1000")
    return inherited
