"""(2026-12-12) Deseret Mutual Master Retirement Plan 2025: new column header, split digits
and "<CATEGORY>: [- -] <par> <cost> <value>" subtotals; options scoped to this plan only."""
import re
import src.schedule_4i_text_parser as sp

OPTS = sp.PLAN_PARSERS["870440163-001"]
H2024 = ("(a) (b) Identity of Issuer, Borrower, Lessor, or Similar Party (c) Coupon Rate (d) Maturity Date "
         "(e) Par or Shares (f) Cost (g) Current Value")
H2025 = ("(a) (b) Identity of Issuer, Borrower, Lessor, or Similar Party Coupon Rate Maturity Date "
         "Par or Shares (d) Cost (e) Current Value")


def test_columns_re_takes_both_years():
    assert re.match(OPTS["columns_re"], H2024) and re.match(OPTS["columns_re"], H2025)
    assert sp._CH_COLUMNS_RE.match(H2024)


def test_named_subtotal():
    m = sp._CH_NAMED_SUBTOTAL_RE.match("LIMITED PARTNERSHIPS: - - 1,665,216,763 1,863,918,481 2,391,631,074")
    assert m and m.group(1) == "LIMITED PARTNERSHIPS"
    assert sp._CH_NAMED_SUBTOTAL_RE.match(sp._ch_clean("OTHER: $ 77,226,399 $ 68,595,698 $ 68,287,730"))
    assert not sp._CH_NAMED_SUBTOTAL_RE.match("LIMITED PARTNERSHIPS: - -")
    assert not sp._CH_NAMED_SUBTOTAL_RE.match(
        "CSI1000JUL26-PREMIUM TRSWAP: CSI 1000 Total Return Swap - 7/24/2026 (9,108,861) - -")
    assert re.match(OPTS["skip_lines"], "- (cid:25)(cid:26) -")


def test_only_deseret_colon_headings_has_options():
    keys = ("columns_re", "word_lines", "heading_subtotals", "skip_lines")
    assert [k for k, o in sp.PLAN_PARSERS.items()
            if o.get("layout") == "colon_headings" and any(o.get(x) for x in keys)] == ["870440163-001"]
