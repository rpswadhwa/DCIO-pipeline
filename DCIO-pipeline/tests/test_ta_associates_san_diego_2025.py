"""(2026-12-14) TA Associates Profit Sharing Plan 2025 (043205796-001, new layout
name_value_total) and San Diego County Construction Laborers' Pension Trust Fund
2025 (956090541-001, shares_value_cost with plan-only options). Line-level checks
only (no PDF); the PDF runs were checked by hand: TA ties to $734,454,984 with
TA Investors/High Street LPs $261.2M; San Diego reconciles every TOTALS line."""
import re
import src.schedule_4i_text_parser as sp

TA = sp.PLAN_PARSERS["043205796-001"]
SD = sp.PLAN_PARSERS["956090541-001"]


def _row_type(opts, name):
    return next((t for p, t in opts["row_asset_types"] if re.search(p, name, re.I)), None)


def test_ta_registry_and_regexes():
    assert TA["layout"] == "name_value_total"
    assert re.match(TA["start_heading"], "TA Associates Profit Sharing Plan")
    assert sp._NVT_TITLE_RE.search("Schedule H, Part IV, Line 4i - Schedule of Assets (Held at End of Year)")
    assert sp._NVT_COLUMNS_RE.search("Lessor or Similar Party Value")
    assert sp._NVT_GRAND_RE.search("Total investments $ 734,454,984").group(1) == "734,454,984"
    m = sp._NVT_ROW_RE.match("TA Investors XIII, L.P.* 144,325,202")
    assert m and m.group(2) == "144,325,202"


def test_ta_lps_typed_only_by_name():
    for n in ("TA Investors XIII, L.P.", "TA Investors IV UK AIV, L.P.", "High Street Partners, L.P."):
        assert _row_type(TA, n) == "Partnership Interest", n
    assert _row_type(TA, "Participant directed brokerage accounts") == "Self-Directed Brokerage Account"
    assert _row_type(TA, "Sirios Overseas Fund, Ltd.") is None  # typed by its Hedge Funds heading


def test_san_diego_options():
    assert SD["layout"] == "shares_value_cost" and SD["one_row_sections"]
    extra = re.compile(SD["extra_section_re"])
    assert extra.match("No. of Units 103-12 Investment Entities").group(1) == "103-12 Investment Entities"
    assert extra.match("Value Short-Term Investment Funds").group(1) == "Short-Term Investment Funds"
    skip = re.compile(SD["skip"], re.I)
    for line in ("Globeflex Capital LP - Mid-Cap", "Globeflex Capital LP - Micro-Cap (Continued)",
                 "TOTALS - GLOBEFLEX CAPITAL LP - MID-CAP $ 34,021,289 $ 27,894,782", "Face"):
        assert skip.match(line), line
    assert not skip.match("TOTALS - COMMON STOCKS $ 53,755,957 $ 43,721,472")


def test_san_diego_retypes_are_name_specific():
    assert _row_type(SD, "Beach Point Dynamic Income Offshore Fund Ltd - Class B") == "Hedge Fund"
    assert _row_type(SD, "Building for America Fund III") == "Partnership Interest"
    for n in ("LSV Emerging Markets Equity Fund", "MetWest Total Return Bond Fund",
              "William Blair Emerging Markets Growth Collective Investment Fund"):
        assert _row_type(SD, n) is None, n


def test_plan_only_options():
    assert [p for p, o in sp.PLAN_PARSERS.items() if o.get("layout") == "name_value_total"] == ["043205796-001"]
    assert [p for p, o in sp.PLAN_PARSERS.items()
            if o.get("extra_section_re") or o.get("one_row_sections")] == ["956090541-001"]
