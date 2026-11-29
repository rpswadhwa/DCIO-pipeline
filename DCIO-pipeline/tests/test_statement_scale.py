"""(2026-11-27) Thousands-scale fixes: squashed label (RWJBarnabas), label only on the statements
page (Amazon, Endeavor), and the printed row type beating the model's label (Amazon)."""
from src.llm_row_extract import _apply_printed_type
from src.statement_scale import _figures_from_text, decide_statement_scale
from src.text_extract import _page_value_scale_factor


def _rows(values, **extra):
    return [{"issuer_name": "", "investment_description": f"Fund {i}", "current_value": str(v),
             "asset_type": "Mutual Fund", **extra} for i, v in enumerate(values)]


def test_squashed_dollars_in_thousands_label():
    assert _page_value_scale_factor("(DollarsinThousands)") == 1000
    assert _page_value_scale_factor("(Dollars in Thousands)") == 1000
    assert _page_value_scale_factor("thousands of participants") == 1


def test_dollar_and_omitted_thousands_labels():  # Exeter Finance, GE HealthCare
    assert _page_value_scale_factor("SUPPLEMENTAL SCHEDULE\n($ thousands)") == 1000
    assert _page_value_scale_factor("December 31, 2025\n(000s omitted)") == 1000
    assert _page_value_scale_factor("($000s)") == 1000
    assert _page_value_scale_factor("Total 1,000 shares $ 5,000") == 1


def test_statement_figures_only_from_investment_lines():
    text = ("Statements of Net Assets Available for Benefits\n(In Thousands)\n"
            "Investments, at fair value $ 43,831,067 $ 34,167,624\nTotal receivables 734,471 426,120")
    assert _figures_from_text(text) == [43831067.0, 34167624.0]


def test_scales_when_rows_match_statement_figure():  # Amazon: rows sum = 43,831,067 exactly
    st = {"page": 7, "in_thousands": True, "figures": [43831067.0, 34167624.0]}
    assert decide_statement_scale(_rows([40000000, 3000000, 831067]), st) == 43831067.0


def test_endeavor_within_two_percent():  # rows 2,153,683 vs fair value 2,184,663 (1.4%)
    st = {"page": 6, "in_thousands": True, "figures": [2184663.0, 2194521.0]}
    assert decide_statement_scale(_rows([2000000, 100000, 53683]), st) == 2184663.0


def test_whole_dollar_schedule_is_not_scaled():  # statements in thousands, schedule in dollars
    st = {"page": 4, "in_thousands": True, "figures": [43831.0]}
    assert decide_statement_scale(_rows([40000000, 3000000, 831067]), st) is None


def test_already_scaled_rows_are_not_rescaled():
    st = {"page": 4, "in_thousands": True, "figures": [43831067.0]}
    assert decide_statement_scale(_rows([40000000000, 3000000000, 831067000]), st) is None


def test_no_thousands_label_no_scale():
    st = {"page": 4, "in_thousands": False, "figures": [43831067.0]}
    assert decide_statement_scale(_rows([40000000, 3000000, 831067]), st) is None


def test_loans_excluded_from_row_sum():
    st = {"page": 4, "in_thousands": True, "figures": [1000000.0]}
    rows = _rows([600000, 300000, 100000]) + [{"investment_description": "Notes receivable from participants",
                                               "current_value": "537997", "asset_type": "Participant Loan"}]
    assert decide_statement_scale(rows, st) == 1000000.0


def test_printed_type_beats_model_label():
    row = {"asset_type": "Mutual Fund", "asset_type_source": "inferred"}
    _apply_printed_type(row, {"printed_type": "COLLECTIVE INVESTMENT TRUST"}, 18, 3, "t")
    assert row == {"asset_type": "Common/Collective Trust Fund", "asset_type_source": "row"}


_GE_P17 = """Registered investment companies:
Dodge & Cox Income Fund 88,230
Fidelity Treasury Only Money Market Fund 12,140
Synthetic guaranteed investment contracts:
Massachusetts Mutual Life Insurance Company:
Goldman Sachs Trust Co Term Fund 2025 696
Goldman Sachs Trust Co Term Fund 2026 9,564
"""


def test_section_heading_retypes_model_mf_rows():  # GE HealthCare (2026-11-28)
    from src.llm_row_extract import _apply_page_headings
    rows = [{"investment_description": d, "asset_type": "Mutual Fund", "asset_type_source": "inferred"}
            for d in ("Dodge & Cox", "Term 2025", "Term 2026")]
    assert _apply_page_headings(rows, ["88,230", "696", "9,564"], _GE_P17, 17) == 2
    assert [r["asset_type"] for r in rows] == ["Mutual Fund", "Stable Value Fund", "Stable Value Fund"]


def test_section_heading_never_beats_printed_row_type():
    from src.llm_row_extract import _apply_page_headings
    rows = [{"investment_description": "T", "asset_type": "Mutual Fund", "asset_type_source": "row"}]
    assert _apply_page_headings(rows, ["696"], _GE_P17, 17) == 0


def test_squashed_text_reread(monkeypatch):  # RWJBarnabas (2026-11-28)
    import src.llm_row_extract as m

    class _Page:
        def extract_text(self, x_tolerance=3):
            return "AmericanFundsGrowthFundofAmerica 1,234" if x_tolerance == 3 else "American Funds Growth Fund of America 1,234"

    class _Pdf:
        pages = [_Page()]
        def __enter__(self): return self
        def __exit__(self, *a): return False

    monkeypatch.setattr(m.pdfplumber, "open", lambda p: _Pdf())
    assert m._get_page_text("x.pdf", 1).startswith("American Funds Growth")


def test_continuation_page_inherits_thousands(monkeypatch):  # CNA (2026-11-28)
    import src.llm_row_extract as m
    texts = {15: "Schedule H, Line 4i\n(In thousands)\nIGT Fund 5,000",
             16: "Identity of issue Current value\nVanguard Intl Growth 92,297",
             17: "Schedule of Assets\nOther 1,000"}
    monkeypatch.setattr(m, "_get_page_text", lambda p, n: texts[n])
    pages = [{"page_number": 15, "scale_multiplier": 1000, "mapped_rows": [{"current_value": "5000000"}]},
             {"page_number": 16, "scale_multiplier": 1, "mapped_rows": [{"current_value": "92297"}]},
             {"page_number": 17, "scale_multiplier": 1, "mapped_rows": [{"current_value": "1000"}]}]
    assert m._inherit_continuation_scale("x.pdf", pages) == 1
    assert float(pages[1]["mapped_rows"][0]["current_value"]) == 92297000
    assert pages[2]["mapped_rows"][0]["current_value"] == "1000"   # own title -> left alone


def test_model_label_kept_when_no_printed_type():
    row = {"asset_type": "Mutual Fund", "asset_type_source": "inferred"}
    _apply_printed_type(row, {"printed_type": ""}, 18, 3, "t")
    assert row["asset_type"] == "Mutual Fund"


_PAYCHEX_P6 = """PAYCHEX, INC. 401(k) INCENTIVE RETIREMENT PLAN
STATEMENTS OF NET ASSETS AVAILABLE FOR BENEFITS
In Thousands
Investments:
Common stock
Paychex ESOP Stock Fund 171,534 231,016
Annuity funds
ClearCourse Group Variable Annuity 4,303 4,490
Mutual funds
Fidelity 500 Index Fund 418,798 342,832
Glenmede Small-Cap Equity Portfolio Fund 38,271 44,695
Total mutual funds 907,275 799,667
Collective investment trusts
JPM CB Large Cap Growth Fund CF-A Class 254,604 249,740
Total collective investment trusts 1,311,183 1,188,378
Notes receivable from participants 28,011 28,973
"""


class _Page:
    def __init__(self, t): self.t = t
    def extract_text(self, **k): return self.t


class _Pdf:
    pages = [_Page("cover"), _Page(_PAYCHEX_P6), _Page("Schedule H line 4i")]
    def __enter__(self): return self
    def __exit__(self, *a): return False


def test_blank_rows_take_statement_heading(monkeypatch):  # Paychex (2026-11-29)
    import src.statement_headings as m
    monkeypatch.setattr(m.pdfplumber, "open", lambda p: _Pdf())
    entries = m.statement_entries("x.pdf", {3})
    rows = [{"issuer_name": "Fidelity", "investment_description": d, "current_value": v, "asset_type": t}
            for d, v, t in [("Fidelity 500 Index Fund", "418798000", ""),
                            ("JPM CB Large Cap Growth Fund CF-A Class", "254604000", ""),
                            ("ClearCourse Group Variable Annuity", "4303000", ""),   # no type heading
                            ("Glenmede Small-Cap Equity Portfolio Fund", "38271000", "Bond"),  # non-MF: kept
                            ("Fidelity 500 Index Fund", "999000", "")]]               # value differs
    assert len(m.retype_rows(rows, entries)) == 2
    assert [r["asset_type"] for r in rows] == ["Mutual Fund", "Common/Collective Trust Fund", "", "Bond", ""]


def test_guessed_mf_takes_collective_heading(monkeypatch):  # Paychex Columbia Trust (2026-11-29)
    import src.statement_headings as m
    monkeypatch.setattr(m.pdfplumber, "open", lambda p: _Pdf())
    entries = m.statement_entries("x.pdf", {3})
    guessed = {"investment_description": "JPM CB Large Cap Growth Fund CF-A Class",
               "current_value": "254604000", "asset_type": "Mutual Fund", "src": "inferred"}
    printed = dict(guessed, src="row")
    real_mf = {"investment_description": "Fidelity 500 Index Fund", "current_value": "418798000",
               "asset_type": "Mutual Fund", "src": "inferred"}
    m.retype_rows([guessed, printed, real_mf], entries, printed=lambda r: r["src"] == "row")
    assert guessed["asset_type"] == "Common/Collective Trust Fund"
    assert printed["asset_type"] == "Mutual Fund"      # printed on the row: never changed
    assert real_mf["asset_type"] == "Mutual Fund"


_SOUTHWEST_NOTE = [(16, """NOTE 3 - FAIR VALUE MEASUREMENTS (in thousands)
Registered investment companies 2,258,639 2,010,112
Common stock 1,234,000 1,100,000
""", 1000)]


def test_blank_rows_add_up_to_printed_type_total():  # Southwest Airlines (2026-11-29)
    import src.statement_headings as m
    rows = [{"investment_description": d, "current_value": v, "asset_type": t} for d, v, t in [
        ("Dodge & Cox Stock Fund", "1500000000", ""),
        ("Vanguard Short-Term Investment Grade", "600000000", ""),
        ("Morgan Stanley Liquidity", "158639000", ""),
        ("Southwest Airlines Co. stock", "1234000000", "Common Stock"),
        ("Some trust fund", "777000000", "")]]
    ch = m.fit_type_totals(rows, m.type_totals_from(_SOUTHWEST_NOTE))
    assert len(ch) == 3
    assert [r["asset_type"] for r in rows] == ["Mutual Fund"] * 3 + ["Common Stock", ""]


def test_ambiguous_fit_stays_blank():
    import src.statement_headings as m
    rows = [{"investment_description": d, "current_value": v, "asset_type": ""} for d, v in [
        ("A", "1000000000"), ("B", "1258639000"), ("C", "1258639000")]]  # B or C: two ways to fit
    assert m.fit_type_totals(rows, m.type_totals_from(_SOUTHWEST_NOTE)) == []
    assert all(r["asset_type"] == "" for r in rows)
