"""Rows whose own line in the PDF prints a mutual-fund type (2026-12-01).

User rule: "if the pdf calls this out as mutual fund then we classify it as mutual fund." The
validator's always-on name rules (asset_type_patterns.non_mf_override_type: commingled / pool /
collective -> CIT, etc.) were built for rows typed MF by a guess. They must not override a type
the filing prints on the row itself: EY 2025 p20 prints "Fidelity Growth Company Commingled Pool
... Mutual fund 2,451,783,254"; the name rule made it a CIT and it loaded nowhere.

run_pipeline writes the keys after extraction; the validator reads them. page_number and row_id
are carried unchanged from extraction to investments_clean.csv (see plan_notes), so they identify
the same row after the cleanup steps rename it.
"""
import json
import os

FILE_NAME = "printed_mf_rows.json"
_MF_TYPES = frozenset({"mutual fund", "index fund", "etf", "target date fund"})   # = validator MF_ASSET_TYPES


def write_printed_mf_rows(supplemental_pages: list, output_dir: str, extra_keys=()) -> int:
    """Writes {pdf_stem: [[page, row_id], ...]} for rows typed MF from their own line. Returns count.

    extra_keys: (pdf_stem, page, row_id) typed MF by the filing's own wording elsewhere -- a note
    line naming them mutual funds whose amount they add up to (statement_headings, 2026-12-10)."""
    out = {}
    for stem, pg, rid in extra_keys or ():
        out.setdefault(stem, []).append([str(pg), str(rid)])
    for page in supplemental_pages or []:
        stem = page.get("pdf_stem")
        if not stem:
            continue
        for r in page.get("mapped_rows") or []:
            if (r.get("asset_type_source") == "row"
                    and str(r.get("asset_type") or "").strip().lower() in _MF_TYPES):
                out.setdefault(stem, []).append([str(r.get("page_number")), str(r.get("row_id"))])
    with open(os.path.join(output_dir, FILE_NAME), "w", encoding="utf-8") as fh:
        json.dump(out, fh)
    return sum(len(v) for v in out.values())


def read_printed_mf_rows(output_dir: str) -> set:
    """{(pdf_stem, page, row_id)} written by this run, or empty when the file is missing."""
    path = os.path.join(output_dir, FILE_NAME)
    if not os.path.exists(path):
        return set()
    with open(path, "r", encoding="utf-8") as fh:
        body = json.load(fh)
    return {(stem, str(p), str(r)) for stem, keys in body.items() for p, r in keys}
