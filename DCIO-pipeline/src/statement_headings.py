"""Statements-page headings type the schedule rows, as the LAST typing rule (2026-11-29).

Paychex 401(k): the Schedule H line 4i (p14) is one flat alphabetical list with no type column and
no headings, so the model left the mutual funds blank and none loaded. The Statements of Net Assets
(p6) of the same PDF lists every fund again, by name and value, under printed headings ("Mutual
funds", "Collective investment trusts").

Runs after every other typing step (printed row type, same-page heading, name patterns, known-fund
lookup, LLM enhancement) and before staging, on the rows those steps produced:
  * a row still blank takes the heading its fund sits under on a statements page;
  * a row typed mutual fund by a guess (not printed on the row) takes a non-MF heading when the
    statements page lists that fund under one -- the PDF says what it is (Paychex's Columbia Trust
    Dividend Income, listed under "Collective investment trusts", 2026-11-29).
A match needs name AND value to agree with exactly one statements line, under a heading that is a
known type label. A type printed on the row itself is never changed. Only pages of the same PDF are
compared; nothing is matched to certified figures.
"""
import os
import re
import sqlite3

import pdfplumber

from .asset_type_patterns import detect_asset_type_strict

_STMT_NUMBER = re.compile(r"\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d{5,}(?:\.\d+)?")
_STMT_TITLE = re.compile(r"statements?\s*of\s*net\s*assets\s*available", re.I)
_TOTAL_LINE = re.compile(r"^\W*total\b", re.I)
_STMT_MAX_PAGES = 40   # statements sit near the front; master-trust filings run to hundreds of pages
_NAME_STOP = frozenset({"fund", "funds", "class", "the", "inc", "llc", "co", "and", "of", "trust",
                        "shares", "share", "portfolio", "index"})
_MF_TYPES = frozenset({"mutual fund", "money market fund", "etf", "mutual fund/collective trust"})


def _known_types():
    from .llm_row_extract import _KNOWN_ASSET_TYPES
    return set(_KNOWN_ASSET_TYPES)


def _name_tokens(text: str) -> set:
    return {t for t in re.findall(r"[a-z0-9]+", (text or "").lower()) if t not in _NAME_STOP and len(t) > 1}


def statement_lines(text: str) -> list:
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
            out.append((_name_tokens(s[:s.find(nums[0])]), float(nums[0].replace(",", "")), current))
    return out


def front_pages(pdf_path: str, skip_pages=(), statements_only: bool = False) -> list:
    """[(page number, text, scale)] for the front pages (statements, notes), minus the schedule pages.

    statements_only: stop at the first page after the statements pages (no notes needed), so a
    filing with no blank rows costs only the few pages up to its statements."""
    from .text_extract import _page_values_are_in_millions, _page_values_are_in_thousands
    out, seen_stmt = [], False
    with pdfplumber.open(pdf_path) as pdf:
        for i, page in enumerate(pdf.pages[:_STMT_MAX_PAGES], start=1):
            if i in skip_pages:
                continue
            text = page.extract_text() or ""
            is_stmt = bool(_STMT_TITLE.search(text[:600]))
            if statements_only and seen_stmt and not is_stmt:
                break
            seen_stmt = seen_stmt or is_stmt
            scale = 1e6 if _page_values_are_in_millions(text) else 1000 if _page_values_are_in_thousands(text) else 1
            out.append((i, text, scale))
    return out


def entries_from(front: list) -> list:
    """[(tokens, value in dollars, scale, type, page)] from the statements pages among `front`."""
    return [(toks, v * scale, scale, t, i)
            for i, text, scale in front if _STMT_TITLE.search(text[:600])
            for toks, v, t in statement_lines(text)]


def statement_entries(pdf_path: str, skip_pages=()) -> list:
    return entries_from(front_pages(pdf_path, skip_pages))


# (2026-11-29) Southwest Airlines and Prisma Health: the schedule prints no types and the statements
# list no funds, but a note prints a total for each type ("Registered investment companies
# 2,258,639"; "Mutual funds $2,318,101,655"). When the still-blank rows that make up that total,
# after the rows already of that type, are the ONLY set of blank rows that fits any printed type
# total, they take that type. Ambiguous or no fit: rows stay blank. Same document only.
_TOTAL_WORD = re.compile(r"^\W*total\s+", re.I)
_MAX_BLANK_ROWS = 80


def type_totals_from(front: list) -> set:
    """{(type, value in dollars, scale, page)} for each 'type label  number' line on the front pages."""
    known = _known_types()
    out = set()
    for i, text, scale in front:
        for line in text.splitlines():
            m = _STMT_NUMBER.search(line)
            if not m:
                continue
            label = _TOTAL_WORD.sub("", re.sub(r"[\$\W]+$", "", line[:m.start()]).strip(" :.-$"))
            if not 6 <= len(label) <= 45:
                continue
            t = detect_asset_type_strict(label)
            if t and t in known:
                out.add((t, float(m.group().replace(",", "")) * scale, scale, i))
    return out


def _value(row) -> float:
    try:
        return float(str(row.get("current_value") or "").replace(",", "").replace("$", ""))
    except ValueError:
        return 0.0


def fit_type_totals(rows: list, totals: set) -> list:
    """Types the blank rows that alone close one printed type total; returns [(row, type, total, page)]."""
    from itertools import combinations
    blank = [r for r in rows if not r.get("asset_type") and _value(r) > 0]
    if not blank or len(blank) > _MAX_BLANK_ROWS or not totals:
        return []
    vals = [_value(r) for r in blank]
    n, all_sum = len(vals), sum(vals)
    max_pick = 4 if n <= 40 else 3
    fits = {}
    for t, total, scale, pg in totals:
        have = sum(_value(r) for r in rows if (r.get("asset_type") or "").strip().lower() == t.lower())
        need = total - have
        if need <= 0:
            continue
        if abs(all_sum - need) <= scale / 2 * (n + 1) + 1:
            fits.setdefault((t, frozenset(range(n))), (total, pg))
        for k in range(1, min(max_pick, n) + 1):
            for comb in combinations(range(n), k):
                s = sum(vals[i] for i in comb)
                if abs(s - need) <= scale / 2 * (k + 1) + 1:
                    fits.setdefault((t, frozenset(comb)), (total, pg))
                if k < n and abs(all_sum - s - need) <= scale / 2 * (n - k + 1) + 1:
                    fits.setdefault((t, frozenset(range(n)) - set(comb)), (total, pg))
    if len(fits) != 1:
        return []                                      # no fit, or more than one way to fit
    (t, idx), (total, pg) = fits.popitem()
    out = []
    for i in sorted(idx):
        blank[i]["asset_type"] = t
        out.append((blank[i], t, total, pg))
    return out


# (2026-12-10) Washington University Retirement Savings Plan 2025: the schedule (p19) prints each
# CREF account as "College Retirement Equities Fund variable annuities", but the plan's own
# fair-value note (p17) prints "CREF Mutual Funds 1,348,324,060" -- exactly the 10 CREF accounts
# other than CREF Money Market, which the note counts under "Money Market Funds". User (2026-12-10):
# when the filing itself calls them mutual funds and the dollars prove which rows it means, our
# code should type them MF ("if you see evidence like you mentioned then shouldn't our code
# automatically put them as MF"). The note wins over the row's printed type ONLY on an exact match.
# No blanket CREF rule: Columbia/NYU/Georgetown never print "mutual fund" for CREF (parked).
_NOTE_MF_LINE = re.compile(
    r"^\W*([A-Za-z][\w&\-]*(?:\s+[A-Za-z][\w&\-]*){0,2}?)\s+mutual\s+funds?\b[\s:$]*"
    r"(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d{5,}(?:\.\d+)?)", re.I)
_NOTE_LABEL_STOP = frozenset({"other", "total", "all", "the", "and", "registered", "investment",
                              "investments", "in", "of", "money", "market", "index", "retail",
                              "institutional", "level"})
# Rows a "<name> Mutual Funds" note line may retype: fund-like vehicles the row text did not
# call a mutual fund. Never stock, bonds, loans, CITs, guaranteed contracts.
_NOTE_RETYPE_FROM = frozenset({"", "variable annuity contract", "separate account"})
_MONEY_MARKET = re.compile(r"money\s*(?:market|mkt)", re.I)


def note_mf_lines(front: list) -> list:
    """[(label words, value in dollars, scale, page)] for 'CREF Mutual Funds 1,348,324,060' note lines."""
    out = []
    for i, text, scale in front:
        for line in text.splitlines():
            m = _NOTE_MF_LINE.match(line.strip())
            if not m:
                continue
            words = m.group(1).split()
            if any(w.lower() in _NOTE_LABEL_STOP for w in words):
                continue
            out.append((words, float(m.group(2).replace(",", "")) * scale, scale, i))
    return out


def fit_note_mf_lines(rows: list, lines: list) -> list:
    """Types MF the rows a note line names, when they add up to its amount; returns [(row, old, total, page)].

    Candidates: rows typed blank / variable annuity / separate account whose name starts with the
    note's label words. All of them must add up to the amount (money-market candidates may be left
    out, as notes count those under money market funds). No match: nothing changes."""
    for words, total, scale, pg in lines:
        lead = re.compile(r"^\W*" + r"\s+".join(re.escape(w) for w in words) + r"\b", re.I)
        cands = [r for r in rows if (r.get("asset_type") or "").strip().lower() in _NOTE_RETYPE_FROM
                 and _value(r) > 0
                 and (lead.match(r.get("issuer_name") or "") or lead.match(r.get("investment_description") or ""))]
        for pick in (cands, [r for r in cands if not _MONEY_MARKET.search(
                f"{r.get('issuer_name') or ''} {r.get('investment_description') or ''}")]):
            if pick and abs(sum(_value(r) for r in pick) - total) <= scale / 2 * (len(pick) + 1) + 1:
                out = []
                for r in pick:
                    out.append((r, r.get("asset_type") or "", total, pg))
                    r["asset_type"] = "Mutual Fund"
                return out
    return []


def heading_for(name: str, value, entries: list):
    """(type, page) when name and value match statements lines under exactly one heading, else None."""
    try:
        value = float(str(value or "").replace(",", "").replace("$", ""))
    except ValueError:
        return None
    row_toks = _name_tokens(name)
    hits = set()
    for toks, v, scale, t, pg in entries:
        if not toks or abs(value - v) > scale / 2 + 1:
            continue
        common = toks & row_toks
        if len(common) >= min(2, len(toks)) and len(common) * 2 >= len(toks):
            hits.add((t, pg))
    types = {t for t, _ in hits}
    if len(types) != 1:
        return None                                    # unplaced or ambiguous
    t = types.pop()
    return (t, min(pg for _, pg in hits)) if t in _known_types() else None


def retype_rows(rows: list, entries: list, printed=lambda r: False) -> list:
    """Applies the rule to row dicts in place; returns [(row, old type, new type, page)]."""
    changes = []
    for row in rows:
        old = row.get("asset_type") or ""
        guessed_mf = old.strip().lower() in _MF_TYPES and not printed(row)
        if old and not guessed_mf:
            continue
        hit = heading_for(f"{row.get('issuer_name', '')} {row.get('investment_description', '')}",
                          row.get("current_value"), entries)
        if not hit:
            continue
        new, pg = hit
        if old and new.lower() in _MF_TYPES:
            continue                                   # already MF-family: only moves away from MF
        row["asset_type"] = new
        changes.append((row, old, new, pg))
    return changes


def apply_statement_headings_db(db_path: str, supplemental_pages: list, plan_info_map: dict,
                                note_mf_keys: list = None) -> int:
    """Runs the rule on the pipeline database's investments, once per PDF. Returns rows changed.

    note_mf_keys: when given, gets (pdf_stem, page, row_id) of rows typed MF by a note line, so the
    validator treats them like a printed mutual-fund type (src/printed_types.py)."""
    from .load_db import _fallback_sponsor_ein
    by_stem = {}
    for p in supplemental_pages:
        stem = p.get("pdf_stem")
        if not stem:
            continue
        d = by_stem.setdefault(stem, {"pdf": "", "pages": set(), "printed": set()})
        d["pdf"] = d["pdf"] or p.get("pdf") or ""
        d["pages"].add(p.get("page_number"))
        for r in p.get("mapped_rows") or []:
            if r.get("asset_type_source") == "row":
                d["printed"].add((r.get("page_number"), r.get("row_id")))
    ein_of = {s: (plan_info_map.get(s) or {}).get("ein") or _fallback_sponsor_ein(s) for s in by_stem}
    ein_count = {}
    for e in ein_of.values():
        ein_count[e] = ein_count.get(e, 0) + 1

    changed = 0
    with sqlite3.connect(db_path) as conn:
        cur = conn.cursor()
        for stem, d in by_stem.items():
            ein = ein_of[stem]
            if ein_count[ein] > 1 or not d["pdf"].lower().endswith(".pdf") or not os.path.exists(d["pdf"]):
                continue                               # rows can't be tied to one PDF: leave them
            pages = sorted(x for x in d["pages"] if x is not None)
            if not pages:
                continue
            cur.execute(
                f"SELECT id, issuer_name, investment_description, asset_type, current_value, page_number, row_id "
                f"FROM investments WHERE sponsor_ein = ? AND page_number IN ({','.join('?' * len(pages))})",
                [ein] + pages)
            rows = [dict(zip(("id", "issuer_name", "investment_description", "asset_type", "current_value",
                              "page_number", "row_id"), r)) for r in cur.fetchall()]
            note_cands = any((r["asset_type"] or "").strip().lower() in _NOTE_RETYPE_FROM for r in rows)
            if not note_cands and not any(not r["asset_type"] or r["asset_type"].strip().lower() in _MF_TYPES
                                          for r in rows):
                continue
            try:
                front = front_pages(d["pdf"], set(pages),
                                    statements_only=all(r["asset_type"] for r in rows) and not note_cands)
            except Exception as exc:
                print(f"    [statement_headings] {stem}: front pages not read ({exc})")
                continue
            entries = entries_from(front)
            for row, old, new, pg in retype_rows(rows, entries,
                                                 printed=lambda r: (r["page_number"], r["row_id"]) in d["printed"]):
                cur.execute("UPDATE investments SET asset_type = ? WHERE id = ?", (new, row["id"]))
                changed += 1
                print(f"    [statement_headings] {stem} p{row['page_number']} "
                      f"{row['investment_description'] or row['issuer_name']!r}: "
                      f"{old or 'blank'} -> {new} (listed under that heading on statements page {pg})")
            # Then the rows still blank: do they alone add up to one printed type total?
            for row, t, total, pg in fit_type_totals(rows, type_totals_from(front)):
                cur.execute("UPDATE investments SET asset_type = ? WHERE id = ?", (t, row["id"]))
                changed += 1
                print(f"    [statement_headings] {stem} p{row['page_number']} "
                      f"{row['investment_description'] or row['issuer_name']!r}: blank -> {t} "
                      f"(blank rows add up to the {t} total {total:,.0f} printed on page {pg})")
            # Then a note line naming a group as mutual funds ("CREF Mutual Funds 1,348,324,060").
            for row, old, total, pg in fit_note_mf_lines(rows, note_mf_lines(front)):
                cur.execute("UPDATE investments SET asset_type = ? WHERE id = ?", ("Mutual Fund", row["id"]))
                changed += 1
                if note_mf_keys is not None:
                    note_mf_keys.append((stem, row["page_number"], row["row_id"]))
                print(f"    [statement_headings] {stem} p{row['page_number']} "
                      f"{row['investment_description'] or row['issuer_name']!r}: {old or 'blank'} -> Mutual Fund "
                      f"(note line on page {pg} calls them mutual funds; rows add up to {total:,.0f})")
        conn.commit()
    return changed
