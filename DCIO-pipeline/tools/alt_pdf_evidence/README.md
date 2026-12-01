# PDF evidence for partnership / JV fund lines (2026-12-01)

Builds an override list for filings whose partnership / JV lines were read into staging
but typed wrong or left blank, so the alternatives router skipped them. Every line is
checked against the filing's own PDF before it goes on the list.

| Step | Script | Output |
|---|---|---|
| 1 | `match_pdf.py` | per staging line: PDF page, printed line, the heading it sits under (headings carry across pages) |
| 2 | `classify.py` | ROUTE (same name + amount printed under a partnership / JV / private-equity / hedge-fund heading, not a security line), HOLD (ROUTE but the plan would pass 110% of certified JV), REVIEW (L.P.-style name, no heading proof) |
| 3 | `approve.py` | the approved list in `config/alt_overrides/` with asset type, sub-class and method |

Inputs are local working files (staging extract, gap list, PDFs from the EFAST bucket).
Read-only: nothing here writes to a table.

Methods written:
- `manual:pdf_heading_evidence_20261201` -- ROUTE and HOLD lines (HOLD approved by the user 2026-12-01).
- `manual:lp_name_20261201` -- REVIEW lines whose fund name or printed line says L.P. / Partnership,
  minus names with bond / note / stock words (user decision 2026-12-01).

Both methods are ack-scoped: the router applies them to their own filing only
(`ALT_OVERRIDE_ACK_SCOPED_REGEX` in `src/post_extract_validator.py`).
Load with `python3.11 -m src.load_alt_overrides --csv config/alt_overrides/jv_typing_20261201.csv [--apply]`,
then re-route the list's acks with `ALT_MANAGER_LLM=0` and run `src.dedup_alt_holdings` on them.
