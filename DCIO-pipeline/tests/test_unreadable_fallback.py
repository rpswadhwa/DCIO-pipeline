"""(2026-11-21) Page-kind rules added to the unreadable fallback for the group-3 filings."""
from src.unreadable_fallback import _money_lines, _header, is_image_body, useful_row_stats


def test_run_on_line_counts_amounts():
    # Entergy master trust: pdfium returns a whole schedule page as one line plus a stamp.
    row = "BOEING CO NOTES 5.930% 05/01/2060 40,536 44,297 "
    text = row * 20 + "\nEIN 11-3567859\n2025 Form 5500\nPage 14 of 135"
    assert _money_lines(text) >= 3
    assert len(_header(text)) <= 700


def test_normal_lines_unchanged():
    assert _money_lines("Vanguard 500 Index 1,234,567\nFidelity Contrafund 2,345,678\nTotal 3,580,245") == 3


def test_image_body_needs_cover_and_no_money():
    title = "Massachusetts Institute of Technology Schedule of Assets (Held at End of Year)"
    assert is_image_body(title, 0.38)
    assert not is_image_body(title, 0.05)
    assert not is_image_body(title + "\nA 1,000,000\nB 2,000,000\nC 3,000,000", 0.6)


def test_useful_row_stats():
    pages = [{"mapped_rows": [
        {"issuer_name": "Vanguard", "current_value": "1,000,000"},
        {"issuer_name": "", "investment_description": "", "current_value": "5,000"},
        {"issuer_name": "See pages 19-22", "current_value": ""},
    ]}]
    assert useful_row_stats(pages) == (1, 1000000.0)


# (2026-12-03) Cox master trust: BNY "Acquisitions & Dispositions" report carries a Line 4i title.
_BODY = "\n".join(f"SEC{i} BOND 1,{i:03d},000 2,{i:03d},000" for i in range(5))


def test_acquisitions_dispositions_page_is_not_schedule_start():
    from src.unreadable_fallback import _is_schedule_start
    for head in (
        "Cox Enterprises, Inc. Master Trust Schedule H - Form 5500 - Line 4i BNY Schedule of "
        "Acausitons ? Dispositons of Assets: December 31 2025 5500 Acquisitions & Dispositions "
        "of Assets within Plan Year",
        "Schedule H Line 4i Acquisitions and Dispositions of Assets",
        "Cox Master Trust Schedule H ~ Form 5500 - Line 4i > BNY ?Schedule of Acquisitons & "
        "Dispositons of Assets: December 31 2025 eee tan 5500 Acquisitions & Disposit?ons a "
        "Assets within Plan Year Security ID Security Description Shares Cost of Acquisitions",
    ):
        assert not _is_schedule_start(head, _BODY)


def test_assets_held_at_end_of_year_page_is_schedule_start():
    from src.unreadable_fallback import _is_schedule_start
    head = ("Cox Enterprises, Inc. Master Trust Schedule H - Form 5500 - Line 4i BNY Schedule of "
            "Assets Held at End of Year; December 31, 2025 Security ID Security Description "
            "Shares Cost Market Value")
    assert _is_schedule_start(head, _BODY)


def test_bny_assets_liabilities_detail_report_is_schedule_start():
    # (2026-12-03) Eversource NUSCO: sideways-scanned BNY detail report, no 4i title.
    from src.unreadable_fallback import _is_schedule_start
    detail = ("> BNY 5500 Assets and Liabilities Detail Report Report ID: NA101E Status: FINAL. "
              "NUSCO RETIREMENT PLAN Beginning of Year End of Year 1/1/2025 12/31/2025")
    summary = ("BNY Assets and Liabilities for 5500 Schedule H Report ID: NA100E Status: FINAL "
               "NUSCO RETIREMENT PLAN Beginning of Year End of Year")
    assert _is_schedule_start(detail, _BODY)
    assert not _is_schedule_start(summary, _BODY)


def test_rotation_found_on_amount_only_page(monkeypatch):
    # (2026-12-03) Eversource p15: Treasury lines, no common words. Upside-down OCR is junk.
    from src import unreadable_fallback as u
    right = "\n".join(f"US TREASURY BILL 0.000% {i+1},622,466.56 {i+1},515,033.08" for i in range(12))
    junk = "SN AUNSVAUL Td %000'0 9z'906'S0?'ve 000 SZ/08/01 GA 920Z/6z/01"
    monkeypatch.setattr(u, "_ocr", lambda pdf, p, dpi, top_fraction=1.0, rotation=0:
                        right if rotation == 90 else junk)
    assert u._detect_rotation("x.pdf", 15) == 90


def test_strict_amount_ignores_noise():
    from src.unreadable_fallback import _ocr_score
    assert _ocr_score("ve'S96'vey'sh 20,227,5 1234.56 12,34") == 0
    assert _ocr_score("CASH 10,546,447.94 -44,424,430.93") == 2
