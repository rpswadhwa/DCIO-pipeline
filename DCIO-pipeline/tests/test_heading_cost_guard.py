"""(2026-12-05) A row with a cost amount is a holding, not a section heading,
even when its value is "-" (Boeing: ALROSA written down to zero)."""
from src.text_extract import _detect_section_heading


def test_zero_value_stock_with_cost_is_not_heading():
    rd = {"issuer_name": "ALROSA PJSC COMMON STOCK RUB 0.5", "cost": "1,274,672", "current_value": "-"}
    assert _detect_section_heading(rd, []) is None


def test_one_dollar_cost_is_not_heading():
    rd = {"issuer_name": "GLOBAL AXCESS CORP COMMON STOCK EUR 0.001", "cost": "1", "current_value": "-"}
    assert _detect_section_heading(rd, []) is None


def test_label_only_row_still_heading():
    assert _detect_section_heading({"issuer_name": "Common Stocks"}, []) is not None
