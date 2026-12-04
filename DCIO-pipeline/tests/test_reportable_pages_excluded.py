"""(2026-12-03) Line 4(j) reportable-transaction and service-provider pages must not be read as
holdings pages. Boeing master trust pp104-105 ("LINE 4(j) - SCHEDULE OF REPORTABLE
TRANSACTIONS") matched the 4i/4j title regex and added purchase/sale lines as holdings."""
from src.text_extract import _is_reportable_or_service_title_page as is_other


def test_reportable_transactions_title_flagged():
    page = ("THE BOEING COMPANY EMPLOYEE RETIREMENT PLANS MASTER TRUST\n"
            "LINE 4(j)- SCHEDULE OF REPORTABLE TRANSACTIONS\n"
            "FOR THE YEAR ENDED DECEMBER 31, 2025\n"
            "Identity of Party Involved Description Purchase Price Selling Price\n")
    assert is_other(page)


def test_service_provider_title_flagged():
    assert is_other("Schedule C\nSERVICE PROVIDER INFORMATION\nName EIN Fees\n")


def test_schedule_of_assets_not_flagged():
    page = ("THE BOEING COMPANY EMPLOYEE RETIREMENT PLANS MASTER TRUST\n"
            "LINE 4(i) - SCHEDULE OF ASSETS (HELD AT END OF YEAR)\n"
            "DECEMBER 31, 2025\n"
            "Identity of Issue Description Cost Current Value\n")
    assert not is_other(page)


def test_combined_title_page_kept():
    # A page whose title block names both schedules is still a holdings page.
    page = ("SCHEDULE H, LINE 4i - SCHEDULE OF ASSETS (HELD AT END OF YEAR)\n"
            "and Line 4j - Schedule of Reportable Transactions follow\n")
    assert not is_other(page)


def test_body_mention_below_title_ignored():
    lines = ["Line 4(i) Schedule of Assets"] + [f"ACME CORP STOCK {i} 1,000 2,000" for i in range(12)]
    lines.append("See schedule of reportable transactions")
    assert not is_other("\n".join(lines))


def test_empty_text():
    assert not is_other("")
    assert not is_other(None)
