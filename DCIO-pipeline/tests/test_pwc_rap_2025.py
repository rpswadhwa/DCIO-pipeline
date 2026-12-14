"""(2026-12-14) PwC Retirement Accumulation Plan for Partners 2025 (920400838-005):
heading_label_subtotals with labelled totals ("Total $ x $ y"), no digit joining
(whole-number coupons), and Egerton Long Short retyped Hedge Fund for this plan only."""
import re
import src.schedule_4i_text_parser as sp

OPTS = sp.PLAN_PARSERS["920400838-005"]


def test_registry_entry():
    assert OPTS["layout"] == "heading_label_subtotals"
    assert OPTS["labelled_totals"] and OPTS["no_digit_join"]
    assert re.match(OPTS["start_heading"], "Retirement Accumulation Plan for Partners of PwC")
    assert re.match(OPTS["columns_re"], "(a) Identity of Issue Investment Description Cost Current Value")


def test_labelled_grand_and_total_label():
    assert sp._HLS_LABELLED_GRAND_RE.search("Total $ 2,226,598,216 $ 2,385,031,098")
    m = sp._HLS_TOTAL_LABEL_RE.match("Total Partnership Interests $ 150,000,000 $ 209,451,092")
    assert m and "209,451,092" in "Total Partnership Interests $ 150,000,000 $ 209,451,092"[m.end():]


def test_egerton_only_row_retype():
    rt = OPTS["row_asset_types"]
    hit = lambda n: next((t for p, t in rt if re.search(p, n, re.I)), None)
    assert hit("EGERTON EGERTON LONG SHORT B EGERTON LONG SHORT B") == "Hedge Fund"
    assert hit("STATE STREET SSGA GLB ALL CAP EQ") is None
    assert hit("BNY MELLON BANK OF NEW YORK MELLON MUTUAL FUND") is None


def test_only_pwc_skips_digit_join():
    assert [pid for pid, o in sp.PLAN_PARSERS.items() if o.get("no_digit_join")] == ["920400838-005"]
