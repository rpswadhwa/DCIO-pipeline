import csv
import gc
import json
import multiprocessing
import os
import pickle
import resource
import subprocess
from datetime import datetime, timezone
from typing import Dict, List


def _rss_mb() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024

import pytesseract
from dotenv import load_dotenv

from .classify_pages import classify_pages
from .data_cleaner import clean_investment_data, parse_investment_row
from .detect_tables import detect_tables
from .ingest import ingest_pdfs, pdf_to_images
from .llm_map import map_rows_with_llm
from .load_db import load_cleaned_pipeline_results, reset_db
from .normalize_images import normalize_pages
from .ocr_passes import run_ocr
from .text_extract import classify_pages_text, extract_tables_and_map, _has_see_attachment, find_attachment_pages, find_structural_investment_pages, find_simple_investment_pages, _SEE_ATTACHMENT_RE, _DETAIL_REFERENCE_RE, expand_continuation_pages
from .utils import ensure_dir, read_env
from .validate import validate_pages

from cleanup_investment_names import cleanup_investments
from enhance_asset_types import enhance_asset_types
from llm_enhance_investments import (
    export_enhanced_csv,
    llm_enhance_investments,
)
from .mf_mapping_enrichment import enrich_mf_classes


def upload_to_s3(file_path: str, s3_path: str):
    if not os.path.exists(file_path):
        print(f"  File not found: {file_path}")
        return False

    try:
        if not s3_path.startswith("s3://"):
            print(f"  Invalid S3 path: {s3_path}")
            return False

        s3_path = s3_path.replace("s3://", "", 1)
        parts = s3_path.split("/", 1)
        bucket = parts[0]
        key_prefix = parts[1] if len(parts) > 1 else ""

        if key_prefix.endswith("/"):
            key_prefix += os.path.basename(file_path)
        elif not key_prefix:
            key_prefix = os.path.basename(file_path)

        import boto3

        s3_client = boto3.client("s3")
        print(f"  Uploading {os.path.basename(file_path)} to s3://{bucket}/{key_prefix}")
        s3_client.upload_file(file_path, bucket, key_prefix)
        return True
    except Exception as exc:
        print(f"  S3 upload failed: {exc}")
        return False


def sync_s3_inputs(s3_input_path: str, input_dir: str) -> None:
    """Sync PDF inputs from S3 into the local input folder when configured."""
    if not s3_input_path:
        return
    if not s3_input_path.startswith("s3://"):
        print(f"  Invalid S3 input path, skipping sync: {s3_input_path}")
        return

    ensure_dir(input_dir)
    print(f"  Syncing PDF inputs from {s3_input_path} to {input_dir}")
    cmd = [
        "aws",
        "s3",
        "sync",
        s3_input_path,
        input_dir,
        "--exclude",
        "*",
        "--include",
        "*.pdf",
        "--region",
        read_env("AWS_REGION", "us-east-1"),
    ]
    subprocess.run(cmd, check=True)
    pdf_count = sum(
        1 for name in os.listdir(input_dir)
        if name.lower().endswith(".pdf")
    )
    print(f"  Local PDF inputs ready: {pdf_count}")


def _write_csv(path: str, rows: List[Dict], preferred_fields: List[str] = None) -> None:
    if not rows:
        return

    preferred_fields = preferred_fields or []
    fieldnames = list(preferred_fields)
    seen = set(fieldnames)

    for row in rows:
        for key in row.keys():
            if key not in seen:
                fieldnames.append(key)
                seen.add(key)

    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)



def _ocr_pdf_worker(
    pdf_path: str,
    pdf_stem: str,
    pdf_images_dir: str,
    dpi: int,
    keywords_yml: str,
    schema_yml: str,
    model: str,
    use_llm: bool,
    llm_provider: str,
    result_path: str,
) -> None:
    """Runs one PDF through the OCR branch in a child process.

    Isolated in its own process so a runaway PDF (the kind that spiked RSS
    from 1.6GB to 31.8GB inside a single 30-minute window and OOM-killed the
    whole 500-PDF batch) can be killed by the parent's watchdog without
    losing progress on every other PDF already processed -- terminating the
    process is also what actually reclaims the OS memory a spike grabbed,
    which an in-process exception/timeout would not do.
    """
    try:
        image_paths = pdf_to_images(pdf_path, pdf_images_dir, dpi=dpi)
    except Exception as exc:
        with open(result_path, "wb") as fh:
            pickle.dump({"error": f"render failed: {exc}"}, fh)
        return

    pdf_pages = [
        {"pdf": pdf_path, "pdf_stem": pdf_stem, "page_number": i, "image_path": img}
        for i, img in enumerate(image_paths, start=1)
    ]
    pdf_pages = classify_pages(pdf_pages, keywords_yml)

    pdf_supp = [p for p in pdf_pages if p.get("is_supplemental") == 1]
    if pdf_supp:
        pdf_supp = normalize_pages(pdf_supp)
        pdf_supp = detect_tables(pdf_supp)
        pdf_supp = run_ocr(pdf_supp)
        pdf_supp = map_rows_with_llm(pdf_supp, schema_yml, model, use_llm=use_llm, provider=llm_provider)

    for img_path in image_paths:
        for path in (img_path, img_path.replace(".png", "_norm.png")):
            try:
                os.remove(path)
            except OSError:
                pass

    with open(result_path, "wb") as fh:
        pickle.dump({"pdf_pages": pdf_pages, "pdf_supp": pdf_supp}, fh)


def _has_useful_extracted_rows(page_data: List[Dict]) -> bool:
    for page in page_data:
        for row in page.get("mapped_rows", []):
            issuer = str(row.get("issuer_name", "") or "").strip()
            desc = str(row.get("investment_description", "") or "").strip()
            value = str(row.get("current_value", "") or "").strip()
            if (issuer or desc) and value and value not in {"**", "-", "nan"}:
                return True
    return False


def _collect_extracted_rows(pages: List[Dict], plan_info_map: Dict[str, Dict], plan_year: int) -> List[Dict]:
    rows = []
    for page in pages:
        pdf_path = page.get("pdf", "")
        pdf_name = os.path.basename(pdf_path) if pdf_path else ""
        pdf_stem = page.get("pdf_stem", "")
        plan_info = plan_info_map.get(pdf_stem, {})

        for mapped_row in page.get("mapped_rows", []):
            row = dict(mapped_row)
            row["pdf_name"] = pdf_name
            row["pdf_stem"] = pdf_stem
            row["sponsor_ein"] = plan_info.get("ein", "")
            row["plan_number"] = plan_info.get("plan_number", "001")
            row["plan_year"] = plan_year
            row["sponsor"] = plan_info.get("sponsor", "")
            row["plan_name"] = plan_info.get("plan_name", "")
            rows.append(row)
    return rows


def main():
    load_dotenv()
    validation_enabled = read_env("VALIDATION_ENABLED", "0") == "1"

    input_dir = read_env("INPUT_DIR", "data/inputs")
    output_dir = read_env("OUTPUT_DIR", "data/outputs")
    images_dir = os.path.join(output_dir, "images")
    ensure_dir(input_dir)
    ensure_dir(output_dir)
    ensure_dir(images_dir)

    dpi = int(read_env("DPI", "350"))
    # LLM_PROVIDER switches extract_tables_and_map's header-normalization calls
    # (e.g. to Gemini while OpenAI credits are out) independent of the OCR
    # row-mapping provider below.
    llm_provider = read_env("LLM_PROVIDER", "openai")
    model = read_env(
        "GEMINI_MODEL" if llm_provider == "gemini" else "OPENAI_MODEL",
        "gemini-2.5-flash" if llm_provider == "gemini" else "gpt-4.1-mini",
    )
    use_llm = read_env("USE_LLM", "1") != "0"
    # OCR row-mapping (map_rows_with_llm) can use a different provider from
    # LLM_PROVIDER above -- kept as its own toggle so the OCR path and the main
    # text-extraction path can each pick OpenAI or Gemini independently.
    ocr_llm_provider = read_env("OCR_LLM_PROVIDER", "gemini")
    ocr_model = read_env(
        "GEMINI_MODEL" if ocr_llm_provider == "gemini" else "OPENAI_MODEL",
        "gemini-2.5-flash" if ocr_llm_provider == "gemini" else "gpt-4.1-mini",
    )
    use_post_llm = read_env("USE_POST_LLM", "1") != "0"
    use_ocr = read_env("USE_OCR", "0") == "1"
    # Full-row LLM extraction (src/llm_row_extract.py): bypasses Camelot/text-regex
    # row parsing entirely and has the LLM read each identified page's raw text and
    # return structured rows directly, instead of just normalizing column headers
    # (that's what the `use_llm`/USE_LLM flag above does). DEFAULT OFF -- opt-in
    # exception path for a capped batch test, mirrors the SECTION_TYPING=1 pattern.
    # Page IDENTIFICATION (classify_pages_text/expand_continuation_pages below) is
    # unchanged either way; only row-level VALUE extraction switches to the LLM.
    llm_full_extract = read_env("LLM_FULL_EXTRACT", "0") == "1"
    llm_full_extract_limit = int(read_env("LLM_FULL_EXTRACT_LIMIT", "100"))
    llm_full_extract_provider = read_env("LLM_FULL_EXTRACT_PROVIDER", "gemini")
    llm_full_extract_model = read_env(
        "LLM_FULL_EXTRACT_MODEL",
        "gemini-2.5-flash" if llm_full_extract_provider == "gemini" else "gpt-4.1-mini",
    )
    llm_full_extract_count = 0

    from .page_overrides import load_page_overrides
    page_overrides = load_page_overrides(read_env("LLM_PAGE_OVERRIDES_FILE", "llm_page_overrides.json"))
    if page_overrides:
        print(f"  Loaded manual page overrides for {len(page_overrides)} plan(s)")

    # Deterministic Schedule H 4i text parser (src/schedule_4i_text_parser.py),
    # registered per plan_master plan_id so it follows a plan across years
    # (new ack_id, new page numbers): for a registered plan's filing it finds
    # its own pages and, when every section reconciles to its printed
    # subtotal, replaces the LLM/Camelot paths below; otherwise those run
    # unchanged. A failed plan_master lookup just disables it for this run.
    sch4i_ack_ids = {}
    try:
        from .schedule_4i_text_parser import registered_ack_ids
        sch4i_ack_ids = registered_ack_ids(
            read_env("ATHENA_WORKGROUP", "primary"), read_env("ATHENA_STAGING_S3", ""))
        print(f"  Schedule 4i text parser registered for {len(sch4i_ack_ids)} filing(s)")
    except Exception as exc:
        print(f"  [sch4i_text_parser] plan_master lookup failed, parser disabled this run: {exc}")

    llm_batch_size = int(read_env("POST_LLM_BATCH_SIZE", "10"))
    llm_max_batches_raw = read_env("POST_LLM_MAX_BATCHES", "")
    llm_max_batches = int(llm_max_batches_raw) if llm_max_batches_raw else None
    plan_year = int(read_env("PLAN_YEAR", "2025"))

    keywords_yml = read_env("KEYWORDS_YML", "config/keywords.yml")
    schema_yml = read_env("SCHEMA_YML", "config/schema.yml")
    schema_sql = read_env("SCHEMA_SQL", "sql/schema.sql")

    db_path = os.path.join(output_dir, "pipeline.db")
    qa_report_path = os.path.join(output_dir, "qa_report.json")
    raw_csv_path = os.path.join(output_dir, "investments_raw.csv")
    clean_csv_path = os.path.join(output_dir, "investments_clean.csv")
    llm_csv_path = os.path.join(output_dir, "investments_clean_llm.csv")
    legacy_csv_path = os.path.join(output_dir, "investments.csv")
    removed_totals_path = os.path.join(output_dir, "removed_total_rows.csv")

    print("=" * 60)
    print("FORM 5500 PIPELINE")
    print("=" * 60)

    s3_input_path = read_env(
        "S3_INPUT_PATH",
        "s3://retirementinsights-bronze/filings_5500_pdf/year=2025/raw/",
    )
    if read_env("SYNC_S3_INPUTS", "1") != "0":
        sync_s3_inputs(s3_input_path, input_dir)

    # Per-plan notes (src/plan_notes.py): admin-written, plan-scoped instructions from the
    # Undercapture Desk. A noted filing finds its pages from the note's headings (unless pages
    # were picked by hand), always goes through the LLM row extractor with the note's advice,
    # then gets the note's rules applied in code. No notes file -> no change to the run.
    plan_notes_by_ack = {}
    try:
        from .plan_notes import load_notes, notes_for_acks
        _notes = load_notes()
        if _notes:
            _acks = [f.rsplit(".", 1)[0] for f in os.listdir(input_dir) if f.lower().endswith(".pdf")]
            plan_notes_by_ack = notes_for_acks(
                _notes, _acks, read_env("ATHENA_WORKGROUP", "primary"), read_env("ATHENA_STAGING_S3", ""))
            print(f"  Plan notes: {len(_notes)} plan(s) noted, {len(plan_notes_by_ack)} filing(s) in this run")
    except Exception as exc:
        print(f"  [plan_notes] lookup failed, notes not applied this run: {exc}")

    if use_ocr:
        print("\n[STEP 1] OCR extraction")
        # classify_pages.py's per-page keyword scan stays on tesseract (fast, already
        # good enough for coarse keyword matching); only ocr_passes.py's row/cell
        # extraction on the small number of flagged pages uses PaddleOCR.
        tesseract_cmd = read_env("TESSERACT_CMD", "")
        if tesseract_cmd:
            pytesseract.pytesseract.tesseract_cmd = tesseract_cmd
        tessdata_prefix = read_env("TESSDATA_PREFIX", "")
        if tessdata_prefix:
            os.environ["TESSDATA_PREFIX"] = tessdata_prefix
        os.environ["OMP_THREAD_LIMIT"] = read_env("OMP_THREAD_LIMIT", "1")

        pages = []
        supplemental_pages = []
        plan_info_map = {}
        per_pdf_timeout_sec = int(read_env("PER_PDF_TIMEOUT_SEC", "300"))

        for fname in sorted(os.listdir(input_dir)):
            if not fname.lower().endswith(".pdf"):
                continue

            pdf_path = os.path.join(input_dir, fname)
            pdf_stem = fname.rsplit(".", 1)[0]
            print(f"  Processing {fname}", flush=True)

            pdf_images_dir = os.path.join(images_dir, pdf_stem)
            result_path = os.path.join(output_dir, f"_ocr_result_{pdf_stem}.pkl")
            try:
                os.remove(result_path)
            except OSError:
                pass

            # Each PDF runs in its own subprocess so a runaway page (the kind
            # that spiked RSS from 1.6GB to 31.8GB inside 30 minutes and
            # OOM-killed the whole 500-PDF batch) can be killed on its own
            # without losing progress on every PDF already processed --
            # terminating the process also reclaims the memory the spike
            # grabbed, which an in-process timeout could not do.
            proc = multiprocessing.Process(
                target=_ocr_pdf_worker,
                args=(
                    pdf_path,
                    pdf_stem,
                    pdf_images_dir,
                    dpi,
                    keywords_yml,
                    schema_yml,
                    ocr_model,
                    use_llm,
                    ocr_llm_provider,
                    result_path,
                ),
            )
            proc.start()
            proc.join(per_pdf_timeout_sec)

            if proc.is_alive():
                print(
                    f"    TIMEOUT after {per_pdf_timeout_sec}s -- killing and "
                    f"skipping {fname}",
                    flush=True,
                )
                proc.terminate()
                proc.join(10)
                if proc.is_alive():
                    proc.kill()
                    proc.join()
                try:
                    os.remove(result_path)
                except OSError:
                    pass
                continue

            if proc.exitcode != 0:
                print(
                    f"    ERROR: worker exited with code {proc.exitcode} for "
                    f"{fname} -- skipping",
                    flush=True,
                )
                try:
                    os.remove(result_path)
                except OSError:
                    pass
                continue

            if not os.path.exists(result_path):
                print(f"    ERROR: no result produced for {fname} -- skipping", flush=True)
                continue

            with open(result_path, "rb") as fh:
                result = pickle.load(fh)
            os.remove(result_path)

            if "error" in result:
                print(f"    ERROR processing {fname}: {result['error']}", flush=True)
                continue

            pages.extend(result["pdf_pages"])
            supplemental_pages.extend(result["pdf_supp"])

            gc.collect()
            print(
                f"    RSS={_rss_mb():.0f}MB pages={len(pages)} "
                f"supplemental_pages={len(supplemental_pages)}",
                flush=True,
            )
    else:
        print("\n[STEP 1] Text/table extraction")
        pages = []
        supplemental_pages = []
        plan_info_map = {}

        for fname in sorted(os.listdir(input_dir)):
            if not fname.lower().endswith(".pdf"):
                continue

            pdf_path = os.path.join(input_dir, fname)
            pdf_stem = fname.rsplit(".", 1)[0]
            print(f"  Processing {fname}")

            classified = classify_pages_text(pdf_path, keywords_yml)
            pages.extend(classified)

            note = plan_notes_by_ack.get(pdf_stem)
            note_pages = []
            if note is not None and pdf_stem not in page_overrides and note.start_heading:
                try:
                    from .plan_notes import find_note_pages
                    note_pages = find_note_pages(pdf_path, note)
                    if note_pages and not note.end_heading:
                        note_pages = expand_continuation_pages(pdf_path, note_pages)
                except Exception as exc:
                    print(f"    [plan_notes] page search failed: {exc}")
                print(f"    [plan_notes] {note.tag}: pages from note headings {note_pages or 'NOT FOUND'}")

            if pdf_stem in page_overrides:
                supp_nums = page_overrides[pdf_stem]
                note_page_source = "manual"
                print(f"    Manual page override active, skipping auto-detection: {supp_nums}")
            elif note_pages:
                supp_nums = note_pages
                note_page_source = "note"
            else:
                note_page_source = "auto"
                supp_nums = [p["page_number"] for p in classified if p.get("is_supplemental") == 1]
                expanded_supp_nums = expand_continuation_pages(pdf_path, supp_nums)
                if expanded_supp_nums != supp_nums:
                    added_pages = [p for p in expanded_supp_nums if p not in supp_nums]
                    print(f"    Continuation pages added: {added_pages}")
                supp_nums = expanded_supp_nums
                print(f"    Supplemental pages: {supp_nums}")

            sch4i_result = None
            # An unregistered plan whose pages are a print the parser knows on
            # sight (Northern Trust's held schedule, 2026-11-13) takes the same
            # path, but only when its printed grand total ties as well.
            # A registered plan whose pinned layout finds nothing that ties gets
            # the same detection: filers change custodian or print from year to
            # year (J&J BNY 2024 -> Northern Trust 2025, Honeywell, Pfizer;
            # 2026-11-14). Detection also runs when the classifier picked no
            # pages (Pfizer's 1,470-page 2025 filing); it scans the whole PDF.
            def _sch4i_try(opts, plan_id, auto):
                from .schedule_4i_text_parser import (
                    find_schedule_4i_pages, is_trustworthy,
                    parse_schedule_4i_pages, print_parse_report,
                )
                layout = opts.get("layout", "default")
                pages = find_schedule_4i_pages(pdf_path, opts["start_heading"], layout)
                print(f"    [sch4i_text_parser] plan_id {plan_id or 'unregistered'} ({layout}): schedule pages {pages}")
                result = parse_schedule_4i_pages(pdf_path, pages, layout, plan_id) if pages else None
                if result is None:
                    print("    [sch4i_text_parser] WARNING: schedule not found/recognized, falling through")
                    return None, pages
                print_parse_report(result)
                if not is_trustworthy(result) or (auto and result["grand_reconciled"] is not True):
                    print("    [sch4i_text_parser] WARNING: totals do not reconcile, falling through")
                    return None, pages
                return result, pages

            sch4i_pages = []
            if pdf_stem in sch4i_ack_ids:
                from .schedule_4i_text_parser import PLAN_PARSERS
                plan_id = sch4i_ack_ids[pdf_stem]
                sch4i_result, sch4i_pages = _sch4i_try(PLAN_PARSERS[plan_id], plan_id, False)
            if sch4i_result is None:
                sch4i_auto = None
                try:
                    from .schedule_4i_text_parser import detect_unregistered_layout
                    sch4i_auto = detect_unregistered_layout(pdf_path, supp_nums)
                except Exception as exc:
                    print(f"    [sch4i_text_parser] layout detection failed: {exc}")
                if sch4i_auto:
                    print(f"    [sch4i_text_parser] recognized layout {sch4i_auto['layout']} on sight")
                    sch4i_result, sch4i_pages = _sch4i_try(sch4i_auto, None, True)
            if sch4i_result is not None:
                supp_nums = sch4i_pages

            if sch4i_result is not None:
                plan_info = {}
                page_data = sch4i_result["pages"]
            elif supp_nums and (note is not None or (
                    llm_full_extract and llm_full_extract_count < llm_full_extract_limit)):
                plan_instructions = note.prompt_addendum() if note is not None else ""
                if note is None:
                    llm_full_extract_count += 1
                    print(f"    [LLM_FULL_EXTRACT {llm_full_extract_count}/{llm_full_extract_limit}] "
                          f"extracting rows via {llm_full_extract_provider}/{llm_full_extract_model}")
                else:
                    print(f"    [plan_notes] {note.tag}: extracting rows via "
                          f"{llm_full_extract_provider}/{llm_full_extract_model} with the plan's note")
                from .llm_row_extract import extract_investments_via_llm
                plan_info = {}
                page_data = extract_investments_via_llm(
                    pdf_path, supp_nums,
                    provider=llm_full_extract_provider,
                    model=llm_full_extract_model,
                    plan_instructions=plan_instructions,
                )
                # Manual page overrides often target scanned (no-text-layer) pages,
                # which the text-based path above can't read at all (pdfplumber
                # returns empty text, so the LLM gets nothing to extract). Retry
                # those same pages via vision before falling through to the
                # whole-document structural/simple fallbacks below, which would
                # otherwise silently grab an unrelated page instead of the one
                # actually requested.
                if (pdf_stem in page_overrides or note is not None) and not _has_useful_extracted_rows(page_data):
                    print(f"    [LLM_FULL_EXTRACT] no usable rows from text layer, "
                          f"retrying pages {supp_nums} via vision")
                    from .llm_vision_extract import extract_investments_via_llm_vision
                    vision_data = extract_investments_via_llm_vision(
                        pdf_path, supp_nums,
                        provider=llm_full_extract_provider,
                        model=llm_full_extract_model,
                        plan_instructions=plan_instructions,
                    )
                    if _has_useful_extracted_rows(vision_data):
                        page_data = vision_data
            else:
                plan_info, page_data = extract_tables_and_map(
                    pdf_path,
                    supp_nums,
                    schema_yml,
                    model,
                    use_llm=use_llm,
                    provider=llm_provider,
                )
            if plan_info:
                plan_info_map[pdf_stem] = plan_info

            if note is None and not _has_useful_extracted_rows(page_data):
                structural_nums = find_structural_investment_pages(pdf_path)
                structural_nums = [p for p in structural_nums if p not in supp_nums]
                if structural_nums:
                    print(f"    Structural fallback pages found: {structural_nums}")
                    fallback_plan_info, fallback_data = extract_tables_and_map(
                        pdf_path,
                        structural_nums,
                        schema_yml,
                        model,
                        use_llm=use_llm,
                        provider=llm_provider,
                    )
                    if fallback_plan_info and not plan_info:
                        plan_info = fallback_plan_info
                        plan_info_map[pdf_stem] = fallback_plan_info
                    if _has_useful_extracted_rows(fallback_data):
                        page_data = fallback_data
                        supp_nums = structural_nums

            # Third-tier fallback: only runs if the keyword classifier AND the structural
            # fallback above have BOTH already found zero usable rows for this PDF. Catches
            # simplified 2-column Schedule-of-Assets formats without loosening the primary
            # detection logic used on every filing.
            if note is None and not _has_useful_extracted_rows(page_data):
                simple_nums = find_simple_investment_pages(pdf_path)
                simple_nums = [p for p in simple_nums if p not in supp_nums]
                if simple_nums:
                    print(f"    Simple-format fallback pages found: {simple_nums}")
                    fallback_plan_info, fallback_data = extract_tables_and_map(
                        pdf_path,
                        simple_nums,
                        schema_yml,
                        model,
                        use_llm=use_llm,
                        provider=llm_provider,
                    )
                    if fallback_plan_info and not plan_info:
                        plan_info = fallback_plan_info
                        plan_info_map[pdf_stem] = fallback_plan_info
                    if _has_useful_extracted_rows(fallback_data):
                        page_data = fallback_data
                        supp_nums = simple_nums

            # (2026-11-16) Fourth tier, unreadable pages (src/unreadable_fallback.py): image-only
            # scans and scrambled text layers (font with no character map: Vanguard, CIBC, Cisco)
            # give the three text-based finders nothing to match, so the filing lands 0 rows. OCR
            # only the unreadable pages to find the Schedule of Assets, then read those pages by
            # vision. Runs only when everything above produced no usable rows. UNREADABLE_FALLBACK=0
            # disables it.
            # (2026-11-21) Also runs when the text tiers left fewer than 3 usable rows -- one junk
            # row from a "see pages 19-22 of the attached report" pointer page used to block it
            # (Wake Forest) -- and the vision rows replace the text rows only when they total
            # more, so a genuine one- or two-holding filing keeps what it had.
            from .unreadable_fallback import useful_row_stats
            text_rows, text_total = useful_row_stats(page_data)
            if (note is None and pdf_stem not in page_overrides
                    and read_env("UNREADABLE_FALLBACK", "1") == "1"
                    and text_rows < 3):
                try:
                    from .unreadable_fallback import find_schedule
                    unread_nums, unread_rot = find_schedule(pdf_path)
                    if unread_nums:
                        from .llm_vision_extract import extract_investments_via_llm_vision
                        vision_data = extract_investments_via_llm_vision(
                            pdf_path, unread_nums,
                            provider=llm_full_extract_provider,
                            model=llm_full_extract_model,
                            rotations=unread_rot,
                        )
                        from .unreadable_fallback import drop_repeated_vision_pages
                        vision_data = drop_repeated_vision_pages(vision_data)
                        if (_has_useful_extracted_rows(vision_data)
                                and useful_row_stats(vision_data)[1] > text_total):
                            n_rows = sum(len(p.get("mapped_rows", [])) for p in vision_data)
                            print(f"    [unreadable] vision read {n_rows} row(s) from pages {unread_nums}")
                            page_data = vision_data
                            supp_nums = unread_nums
                        else:
                            print(f"    [unreadable] vision found no usable rows on pages {unread_nums}")
                except Exception as exc:
                    print(f"    [unreadable] fallback skipped: {exc}")

            # Attachment page handling: if any row says "see attachment",
            # scan pages after the last supplemental page for the actual data
            if supp_nums and _has_see_attachment(page_data):
                # Use the earliest page where "see attachment" was found as the
                # starting point — attachment data follows immediately after that page
                see_attach_page_nums = [
                    page["page_number"] for page in page_data
                    if any(
                        _SEE_ATTACHMENT_RE.search(str(row.get("issuer_name", "") or ""))
                        or _SEE_ATTACHMENT_RE.search(str(row.get("investment_description", "") or ""))
                        for row in page.get("mapped_rows", [])
                    )
                ]
                last_sup = min(see_attach_page_nums) if see_attach_page_nums else max(supp_nums)
                attachment_nums = find_attachment_pages(pdf_path, last_sup, keywords_yml, ignore_negatives=True)
                if attachment_nums:
                    print(f"    Attachment pages found: {attachment_nums}")
                    _, attach_data = extract_tables_and_map(
                        pdf_path, attachment_nums, schema_yml, model, use_llm=use_llm,
                        provider=llm_provider,
                    )
                    # Drop the summary "see attachment" rows — detail is now in attach_data
                    for page in page_data:
                        page["mapped_rows"] = [
                            r for r in page.get("mapped_rows", [])
                            if not _SEE_ATTACHMENT_RE.search(str(r.get("issuer_name", "") or ""))
                        ]
                    supplemental_pages.extend(attach_data)

            # Drop rollup rows that point to detail exhibits already selected for extraction,
            # such as "refer to Exhibit A - investments". This mirrors see-attachment
            # behavior without triggering a broad forward scan.
            for page in page_data:
                page["mapped_rows"] = [
                    r for r in page.get("mapped_rows", [])
                    if not _DETAIL_REFERENCE_RE.search(
                        " ".join(
                            str(r.get(field, "") or "")
                            for field in ("issuer_name", "investment_description", "asset_type", "current_value")
                        )
                    )
                ]

            # Section-typing correction stage (src/section_typing.py): re-type rows by
            # their PDF section and drop CIT / subtotal / duplicate junk -- AFTER
            # extraction, BEFORE the final validator -- so non-MF holdings (bonds,
            # stocks, treasuries, collective trusts) are excluded from plan_mf_history_v3.
            # EXCEPTION PATH ONLY: DEFAULT OFF. The normal full run does NOT touch the
            # ~44K good plans with this. It is enabled (SECTION_TYPING=1) only for the
            # targeted re-run over flagged over-capture / quarantine plans, then swapped
            # in per-ACK. Conservative (only downgrades non-MF).
            if read_env("SECTION_TYPING", "0") == "1":
                try:
                    from .section_typing import apply_section_typing_stage
                    _st_stats = apply_section_typing_stage(page_data, pdf_path)
                    if any(_st_stats.values()):
                        print(f"    Section-typing: {_st_stats}")
                except Exception as _st_exc:
                    print(f"    [section-typing] stage skipped: {_st_exc}")

            # The note's rules run last so nothing above re-types or re-scales after them.
            if note is not None and sch4i_result is None:
                try:
                    from .plan_notes import apply_rules, write_report
                    note_report = apply_rules(page_data, note)
                    write_report(pdf_stem, note, supp_nums, note_page_source, note_report, output_dir)
                    acts = {}
                    for e in note_report:
                        acts[e["action"]] = acts.get(e["action"], 0) + 1
                    print(f"    [plan_notes] {note.tag}: {len(note_report)} row(s) read {acts}")
                except Exception as exc:
                    print(f"    [plan_notes] rules not applied: {exc}")

            supplemental_pages.extend(page_data)

    print("\n[STEP 2] QA report")
    qa = validate_pages(supplemental_pages, schema_yml)
    with open(qa_report_path, "w", encoding="utf-8") as handle:
        json.dump(qa, handle, ensure_ascii=True, indent=2)

    print("\n[STEP 3] Raw extraction export")
    raw_rows = _collect_extracted_rows(supplemental_pages, plan_info_map, plan_year)

    # STEP 3.5: OCR fallback escalation. DEFAULT OFF (OCR_FALLBACK_ENABLED=0) so this
    # never changes behavior of any run that doesn't explicitly opt in. Only applies
    # when this run itself used text extraction (use_ocr=0) -- an OCR-mode run has
    # nothing further to escalate to. See src/ocr_fallback.py for the trigger design:
    # compares this run's own fresh, all-asset-types extraction total (NOT
    # plan_mf_history_v3) against certified amt_mutual_funds, under-capture direction only.
    if read_env("OCR_FALLBACK_ENABLED", "0") == "1" and not use_ocr:
        print("\n[STEP 3.5] OCR fallback escalation (under-capture check)")
        ocr_fallback_dry_run = read_env("OCR_FALLBACK_DRY_RUN", "1") != "0"
        try:
            from .ocr_fallback import identify_undercapture_pdfs
            from .post_extract_validator import load_reference

            ref_glue_db = read_env("VALIDATION_REF_GLUE_DB", read_env("VALIDATION_GLUE_DB", "default"))
            ref_table = read_env("VALIDATION_REF_TABLE", "")
            ref_workgroup = read_env("ATHENA_WORKGROUP", "primary")
            ref_s3_staging = read_env("ATHENA_STAGING_S3", "")

            if not ref_table or not ref_s3_staging:
                print("  Skipped: VALIDATION_REF_TABLE / ATHENA_STAGING_S3 not set")
            else:
                reference = load_reference(ref_glue_db, ref_table, ref_workgroup, ref_s3_staging)
                # Only escalate to OCR when a PDF's fresh extraction total came back
                # as an exact $0 -- a total extraction failure, not a partial gap.
                flagged = identify_undercapture_pdfs(raw_rows, reference)
                flagged_with_pdf = {
                    stem: info for stem, info in flagged.items()
                    if os.path.exists(os.path.join(input_dir, f"{stem}.pdf"))
                }
                print(f"  Under-capturing PDFs flagged: {len(flagged)} "
                      f"(of which {len(flagged_with_pdf)} have a local PDF available)")
                for stem, info in flagged_with_pdf.items():
                    print(f"    {stem}: extracted={info['extracted_total']:.0f} "
                          f"certified={info['certified']:.0f} gap_pct={info['gap_pct']:.1%}")

                if ocr_fallback_dry_run:
                    _write_csv(
                        os.path.join(output_dir, "ocr_fallback_candidates.csv"),
                        [dict(pdf_stem=stem, **info) for stem, info in flagged_with_pdf.items()],
                    )
                    print("  DRY RUN (OCR_FALLBACK_DRY_RUN=1): candidates written to "
                          "ocr_fallback_candidates.csv; no OCR run, no rows merged")
                else:
                    per_pdf_timeout_sec = int(read_env("PER_PDF_TIMEOUT_SEC", "300"))
                    for stem, info in flagged_with_pdf.items():
                        pdf_path = os.path.join(input_dir, f"{stem}.pdf")

                        # Vision-based escalation: when this plan has a manual page
                        # override (every plan reprocessed via process_page_request.sh
                        # has one), the target pages are already known, so skip
                        # _ocr_pdf_worker's classify_pages -> detect_tables -> run_ocr
                        # chain entirely -- that chain depends on pytesseract, which
                        # crashes with TesseractNotFoundError when the tesseract binary
                        # isn't installed on the host (classify_pages.py's OCR call is
                        # only wrapped in `except RuntimeError`, which doesn't catch
                        # it). Sending the rasterized page image straight to the vision-
                        # capable LLM removes that dependency and handles genuinely
                        # scanned (no-text-layer) pages the text path can't read at all.
                        if stem in page_overrides:
                            vision_pages = page_overrides[stem]
                            print(f"    OCR escalation (vision, pages {vision_pages}): {stem}")
                            try:
                                from .llm_vision_extract import extract_investments_via_llm_vision
                                ocr_supp = extract_investments_via_llm_vision(
                                    pdf_path, vision_pages,
                                    provider=ocr_llm_provider, model=ocr_model,
                                )
                            except Exception as vision_exc:
                                print(f"      ERROR: vision escalation failed for {stem}: {vision_exc}")
                                continue

                            for page in ocr_supp:
                                for row in page.get("mapped_rows", []):
                                    row["extraction_method"] = "vision"
                            ocr_new_rows = _collect_extracted_rows(ocr_supp, plan_info_map, plan_year)
                            print(f"      Vision extracted {len(ocr_new_rows)} rows for {stem}")

                            raw_rows.extend(ocr_new_rows)
                            supplemental_pages.extend(ocr_supp)
                            continue

                        print(f"    OCR escalation: {stem}")
                        pdf_images_dir = os.path.join(images_dir, stem)
                        result_path = os.path.join(output_dir, f"_ocr_fallback_result_{stem}.pkl")
                        try:
                            os.remove(result_path)
                        except OSError:
                            pass

                        proc = multiprocessing.Process(
                            target=_ocr_pdf_worker,
                            args=(pdf_path, stem, pdf_images_dir, dpi, keywords_yml,
                                  schema_yml, ocr_model, use_llm, ocr_llm_provider, result_path),
                        )
                        proc.start()
                        proc.join(per_pdf_timeout_sec)

                        if proc.is_alive():
                            print(f"      TIMEOUT after {per_pdf_timeout_sec}s -- skipping {stem}")
                            proc.terminate()
                            proc.join(10)
                            if proc.is_alive():
                                proc.kill()
                                proc.join()
                            try:
                                os.remove(result_path)
                            except OSError:
                                pass
                            continue

                        if proc.exitcode != 0 or not os.path.exists(result_path):
                            print(f"      ERROR: OCR fallback worker failed for {stem} "
                                  f"(exitcode={proc.exitcode})")
                            continue

                        with open(result_path, "rb") as fh:
                            ocr_result = pickle.load(fh)
                        os.remove(result_path)

                        if "error" in ocr_result:
                            print(f"      ERROR: {ocr_result['error']}")
                            continue

                        ocr_supp = ocr_result.get("pdf_supp", [])
                        for page in ocr_supp:
                            for row in page.get("mapped_rows", []):
                                row["extraction_method"] = "ocr"
                                # OCR pages have no dedicated "Type" column (the asset-type
                                # label sits inline in the identity/description cell), so
                                # map_rows_with_llm's column mapping never populates
                                # asset_type -- every OCR row comes back blank otherwise.
                                # Mirrors the same per-row type inference the Camelot/text
                                # path already applies (text_extract.py's parse_investment_row
                                # calls). Confirmed needed on Toyota (ack_id
                                # 20251008114247NAL0009333472001): without this, OCR
                                # correctly separates "Commingled fund" from the dollar
                                # value but nothing ever reads that label into asset_type.
                                parsed = parse_investment_row(row)
                                row["issuer_name"] = parsed["issuer_name"]
                                row["investment_description"] = parsed["investment_description"]
                                row["asset_type"] = parsed["asset_type"]
                        ocr_new_rows = _collect_extracted_rows(ocr_supp, plan_info_map, plan_year)
                        print(f"      OCR extracted {len(ocr_new_rows)} rows for {stem}")

                        # Merge back into the normal row-processing flow so every downstream
                        # step (cleanup, DB load, LLM enhancement, validation) applies unchanged.
                        raw_rows.extend(ocr_new_rows)
                        supplemental_pages.extend(ocr_supp)
        except Exception as _ocr_fb_exc:
            print(f"  [ocr-fallback] stage skipped due to error: {_ocr_fb_exc}")

    _write_csv(
        raw_csv_path,
        raw_rows,
        preferred_fields=[
            "issuer_name",
            "investment_description",
            "asset_type",
            "par_value",
            "cost",
            "current_value",
            "units_or_shares",
            "page_number",
            "row_id",
            "pdf_name",
            "pdf_stem",
            "sponsor_ein",
            "plan_number",
            "plan_year",
            "sponsor",
            "plan_name",
        ],
    )
    print(f"  Extracted rows: {len(raw_rows)}")

    print("\n[STEP 4] Rule-based cleanup")
    clean_rows, removed_totals = clean_investment_data(
        raw_rows,
        preserve_loans=True,
        remove_dupes=True,
        verbose=True,
    )
    _write_csv(removed_totals_path, removed_totals)

    # (2026-11-27) Schedule printed with no scale label while the statements page says "in
    # thousands" and its investments figure matches the rows (Amazon, Endeavor). See statement_scale.
    try:
        from .statement_scale import apply_statement_scale
        apply_statement_scale(clean_rows, supplemental_pages,
                              provider=llm_full_extract_provider, model=llm_full_extract_model)
    except Exception as _ss_exc:
        print(f"  [statement_scale] skipped due to error: {_ss_exc}")

    print("\n[STEP 5] Rebuild database")
    reset_db(db_path, schema_sql)
    load_cleaned_pipeline_results(db_path, supplemental_pages, pages, clean_rows, plan_info_map, plan_year=plan_year)

    print("\n[STEP 6] Rule-based post-processing")
    cleanup_investments(db_path, verbose=True)
    enhance_asset_types(db_path, verbose=True)

    pre_llm_csv_path = os.path.join(output_dir, "investments_pre_llm.csv")
    export_enhanced_csv(db_path, pre_llm_csv_path, verbose=True)
    print(f"  Pre-LLM snapshot saved: {pre_llm_csv_path}")

    llm_updates = 0
    if use_post_llm:
        print("\n[STEP 7] LLM enhancement")
        if os.getenv("OPENAI_API_KEY"):
            llm_updates = llm_enhance_investments(
                db_path,
                batch_size=llm_batch_size,
                max_batches=llm_max_batches,
                verbose=True,
            )
        else:
            print("  OPENAI_API_KEY not set. Skipping late-stage LLM enhancement.")
    else:
        print("\n[STEP 7] LLM enhancement skipped (USE_POST_LLM=0)")

    # (2026-11-29) Last typing rule: rows every rule above left blank, or typed MF by a guess, take
    # the heading their fund sits under on the same PDF's statements page (Paychex). See statement_headings.
    _note_mf_keys = []   # rows a note line calls mutual funds -> kept MF like a printed type
    try:
        from .statement_headings import apply_statement_headings_db
        _sh = apply_statement_headings_db(db_path, supplemental_pages, plan_info_map, _note_mf_keys)
        if _sh:
            print(f"  [statement_headings] {_sh} row(s) typed from statements-page headings")
    except Exception as _sh_exc:
        print(f"  [statement_headings] skipped due to error: {_sh_exc}")

    # (2026-12-01) Rows whose OWN line prints a mutual-fund type ("Mutual fund" in the type column).
    # The validator's name rules (commingled/pool/collective -> CIT) must not override what the
    # PDF prints -- user: "if the pdf calls this out as mutual fund then we classify it as mutual
    # fund" (EY p20 "Fidelity Growth Company Commingled Pool ... Mutual fund", $2.45B lost).
    try:
        from .printed_types import write_printed_mf_rows
        _pm = write_printed_mf_rows(supplemental_pages, output_dir, _note_mf_keys)
        print(f"  [printed_types] {_pm} row(s) print a mutual-fund type on the row")
    except Exception as _pm_exc:
        print(f"  [printed_types] skipped due to error: {_pm_exc}")

    print("\n[STEP 8] Exports")
    export_enhanced_csv(db_path, clean_csv_path, verbose=True)
    export_enhanced_csv(db_path, legacy_csv_path, verbose=True)
    if llm_updates > 0:
        export_enhanced_csv(db_path, llm_csv_path, verbose=True)

    # (2026-11-03) Parallel chunk workers (src/batch_chunks.py run) extract side by side but must
    # not write the Iceberg tables at the same time (concurrent DELETE/INSERT commits on the same
    # table conflict). With PIPELINE_WRITE_LOCK set, steps 9-13 wait for an exclusive lock on that
    # file; it is held until this process exits. Unset (every other caller): no lock, no change.
    write_lock_path = read_env("PIPELINE_WRITE_LOCK", "")
    if write_lock_path:
        import fcntl
        print(f"\n[WRITE LOCK] waiting for {write_lock_path}", flush=True)
        _write_lock = open(write_lock_path, "a")
        fcntl.flock(_write_lock, fcntl.LOCK_EX)
        print("[WRITE LOCK] acquired", flush=True)

    s3_bucket = read_env("S3_BUCKET_PATH", "")
    if s3_bucket:
        print("\n[STEP 9] Upload database to S3")
        upload_to_s3(db_path, s3_bucket)
    else:
        print("\n[STEP 9] S3 upload skipped (S3_BUCKET_PATH not set)")

    from .stable_value_pipeline_hook import batch_ack_ids, run_stable_value_pipeline_step
    current_batch_acks = batch_ack_ids(clean_rows)
    downstream_errors = []
    staging_completed = False
    validation_start = validation_end = None
    counts = dict(passed=0, failed=0, skipped=0)

    def route_current_batch():
        sv_note_rows = os.path.join(output_dir, "plan_notes", "sv_note_rows.json")
        if os.path.exists(sv_note_rows):
            os.environ["PLAN_NOTES_SV_ROWS"] = sv_note_rows   # read by the router subprocess
        return run_stable_value_pipeline_step(
            ack_ids=current_batch_acks, staging_completed=staging_completed,
            output_dir=output_dir,
            database=read_env("VALIDATED_GLUE_DB", "default"),
            workgroup=read_env("ATHENA_WORKGROUP", "primary"),
            athena_output=read_env("ATHENA_STAGING_S3", "") or "s3://retirementinsights-reference/athena-results/",
            region=read_env("AWS_REGION", "us-east-1"),
            summary_database=read_env("VALIDATION_SUMMARY_GLUE_DB", read_env("VALIDATED_GLUE_DB", "default")),
            summary_table=read_env("VALIDATION_SUMMARY_TABLE", "plan_mf_history_validation_summary"),
            validation_start=validation_start, validation_end=validation_end,
            validation_count=sum(counts.values()), upstream_errors=downstream_errors,
            warehouse=read_env("STABLE_VALUE_WAREHOUSE", "") or None,
            report_bucket=read_env("STABLE_VALUE_REPORT_BUCKET", "retirementinsights-reference"),
        )

    if validation_enabled:
        from .post_extract_validator import run_post_extract_validation
        print("\n[STEP 10] Post-extraction validation")
        validation_start = datetime.now(timezone.utc).isoformat()
        try:
            counts = run_post_extract_validation(
                db_path=db_path,
                glue_db=read_env("VALIDATION_REF_DB", "default"),
                ref_table=read_env("VALIDATION_REF_TABLE", "plan_master_index_universe"),
                workgroup=read_env("ATHENA_WORKGROUP", "primary"),
                s3_staging=read_env("ATHENA_STAGING_S3", ""),
                tolerance=float(read_env("VALIDATION_TOLERANCE", "0.05")),
                validated_s3=read_env("VALIDATED_S3_PATH",
                    "s3://retirementinsights-silver/tables/plan_mf_history_v3/"),
                error_s3=read_env("VALIDATION_ERROR_S3_PATH",
                    "s3://retirementinsights-silver/tables/plan_mf_history_validation_errors/"),
                validated_glue_db=read_env("VALIDATED_GLUE_DB", "default"),
                validated_table=read_env("VALIDATED_TABLE", "plan_mf_history_v3"),
                error_table=read_env("VALIDATION_ERROR_TABLE", "plan_mf_history_validation_errors"),
                summary_table=read_env("VALIDATION_SUMMARY_TABLE", "plan_mf_history_validation_summary"),
                summary_glue_db=read_env("VALIDATION_SUMMARY_GLUE_DB",
                    read_env("VALIDATED_GLUE_DB", "default")),
                manual_review_tolerance=float(read_env("MANUAL_REVIEW_TOLERANCE", "0.10")),
            )
        except Exception as exc:
            downstream_errors.append(f"Staging/validation failed: {exc}")
            route_current_batch()
            print("PIPELINE INCOMPLETE: staging/validation failed", flush=True)
            raise SystemExit(1) from exc
        validation_end = datetime.now(timezone.utc).isoformat()
        staging_completed = bool(read_env("HOLDINGS_STAGING_TABLE", "").strip())
        print(f"  {counts['passed']} passed, {counts['failed']} failed, {counts['skipped']} skipped")

        # Step 11: Copy asset_class/sub_asset_class into MF table and backfill mapping
        if read_env("ENRICH_MF_ENABLED", "1") != "0":
            print("\n[STEP 11] MF asset class copy + mapping backfill")
            try:
                mf_db = read_env("VALIDATED_GLUE_DB", "default")
                mf_table = read_env("VALIDATED_TABLE", "plan_mf_history_v3")
                mapping_db = os.getenv("FUND_MAPPING_GLUE_DB", mf_db)
                mapping_table = read_env("FUND_MAPPING_TABLE", "fund_intelligence_mapping_mf")
                overwrite = read_env("ENRICH_MF_OVERWRITE", "0") == "1"

                # Chunk runner: this batch's filings only; it runs a whole-table pass per chunk.
                scoped = read_env("ENRICH_MF_BATCH_SCOPED", "0") == "1"
                enrich_mf_classes(
                    mf_db=mf_db,
                    mf_table=mf_table,
                    mapping_db=mapping_db,
                    mapping_table=mapping_table,
                    workgroup=read_env("ATHENA_WORKGROUP", "primary"),
                    s3_staging=read_env("ATHENA_STAGING_S3", ""),
                    overwrite_existing=overwrite,
                    ack_ids=list(current_batch_acks) if scoped else None,
                )
                print(f"  ✓ MF classes copied + unmapped names backfilled"
                      f" ({len(current_batch_acks)} filings)" if scoped else "  ✓ MF classes copied + unmapped names backfilled")
            except Exception as exc:
                print(f"  ⚠ MF enrichment step failed: {exc}")
                downstream_errors.append(f"MF enrichment failed: {exc}")
        else:
            print("\n[STEP 11] MF enrichment skipped (ENRICH_MF_ENABLED=0)")
    else:
        print("\n[STEP 10] Validation skipped (VALIDATION_ENABLED not set)")

    if page_overrides:
        # Manual single-plan reprocess (e.g. via process_page_request.sh). Step 11
        # above only seeds PENDING_AI placeholders and copies ALREADY-classified
        # mappings -- it never resolves PENDING_AI into real values. That requires
        # the separate run_classification.py script (regex-based asset_class/
        # asset_sub_class SQL + sponsor matching), which used to be a second shell
        # step callers had to remember to run. Triggering it here instead, scoped
        # to the override ack_id(s), means a manual run can never silently skip it
        # (e.g. J&J entity 1, 2026-10-02: the standalone step was skipped, leaving
        # 2 of 8 rows stuck at asset_class='PENDING_AI').
        print("\n[STEP 12] Classification (auto-triggered for manually-overridden plan(s))")
        ack_ids_csv = ",".join(page_overrides.keys())
        repo_root = os.path.join(os.path.dirname(__file__), "..")
        result = subprocess.run(
            ["python3.11", "run_classification.py"],
            cwd=repo_root,
            env={**os.environ, "ACK_IDS": ack_ids_csv},
        )
        if result.returncode != 0:
            print(f"  ⚠ Classification step failed (exit {result.returncode}) for {ack_ids_csv}")
            downstream_errors.append(f"Classification failed with exit code {result.returncode}")
        else:
            print(f"  ✓ Classification complete for {ack_ids_csv}")


    print("\n[STEP 13] Stable value routing (mandatory, current batch)")
    routing_report = route_current_batch()

    if read_env("STAGE_REPORT_ENABLED", "0") == "1":
        print("\n[STEP 12] Stage comparison reports")
        try:
            from .stage_report import generate_stage_compare, generate_stage_pivot

            data_dir = os.path.join(os.path.dirname(__file__), "..", "data", "outputs")
            compare_path = generate_stage_compare(data_dir, "/tmp")
            pivot_path = generate_stage_pivot(data_dir, "/tmp")
            print(f"  stage_compare -> {compare_path}")
            print(f"  stage_pivot   -> {pivot_path}")
        except ImportError:
            print("  stage report skipped: stage_report module not available")
        except Exception as exc:
            print(f"  stage report failed: {exc}")
    else:
        print("\n[STEP 12] Stage comparison reports skipped (STAGE_REPORT_ENABLED=0)")

    print("\n" + "=" * 60)
    if routing_report['status'] != 'COMPLETED':
        print("PIPELINE INCOMPLETE: downstream processing did not complete")
        print("=" * 60)
        raise SystemExit(1)
    print("PIPELINE COMPLETE")
    print("=" * 60)


if __name__ == "__main__":
    main()
