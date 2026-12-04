"""(2026-12-03) A continuation page that lacks the header page's leading column (Boeing master
trust: party-in-interest "*" column on p26 only) must shift the whole reused column map, or the
cost column is read as the issuer name and the real names are lost."""
import pandas as pd

from src.text_extract import _shift_reused_map_for_dropped_lead_columns as shift

HEADER_MAP = {1: "issuer_name", 2: "cost", 3: "current_value"}


def test_narrower_continuation_table_is_shifted():
    df = pd.DataFrame([
        ["AEP TEXAS INC CALLABLE NOTES FIXED 3.8%", "98,313", "96,434"],
        ["AEP TEXAS INC CALLABLE NOTES FIXED 5.85%", "11,502,662", "11,393,089"],
        ["AMAZON.COM INC COMMON STOCK USD 0.01", "105,969,098", "147,624,624"],
    ])
    assert shift(df, 0, dict(HEADER_MAP)) == {0: "issuer_name", 1: "cost", 2: "current_value"}


def test_same_width_table_unchanged():
    df = pd.DataFrame([["*", "JP MORGAN TRUST 2024-1", "3,003,660", "3,070,416"]] * 3)
    assert shift(df, 0, dict(HEADER_MAP)) == HEADER_MAP


def test_no_shift_when_shifted_name_column_is_numeric():
    df = pd.DataFrame([["1,000", "2,000", "3,000"]] * 3)
    assert shift(df, 0, dict(HEADER_MAP)) == HEADER_MAP


def test_no_shift_when_mapped_column_would_go_negative():
    m = {0: "issuer_name", 1: "cost", 2: "current_value"}
    df = pd.DataFrame([["ACME", "1,000"]] * 3)
    assert shift(df, 0, dict(m)) == m


def test_field_on_dropped_lead_column_goes_with_it():
    # (2026-12-04) In the pipeline the LLM header step also labels Boeing's "*" column.
    m = {0: "party_in_interest", 1: "issuer_name", 2: "cost", 3: "current_value"}
    df = pd.DataFrame([
        ["7WIRE VENTURES FUND III, L.P.", "497,653", "375,070"],
        ["AMAZON.COM INC COMMON STOCK USD 0.01", "105,969,098", "147,624,624"],
    ])
    assert shift(df, 0, dict(m)) == {0: "issuer_name", 1: "cost", 2: "current_value"}
