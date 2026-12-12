"""(2026-12-12) UFCW Consolidated + M&T 2025 prints: each plan's own column header finds its pages."""
import re
import src.schedule_4i_text_parser as sp


def test_ufcw_header():
    rx = sp.PLAN_PARSERS["586101602-001"]["columns_re"]
    assert re.search(rx, "(a) Identity of issuer, borrower, lessor, or similar party Description Maturity Date "
                         "Rate of Interest Value or Shares Cost Current Value")


def test_mt_header():
    rx = sp.PLAN_PARSERS["160538020-002"]["columns_re"]
    assert re.search(rx, "Description Date Shares/Par Value Cost Current Value")
    assert not re.search(rx, "Maturity")
