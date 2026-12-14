"""(2026-12-14) Wells Fargo & Company Cash Balance Plan 2025 (410449260-001):
colon_heading_totals with plan-only options. Line-level checks only (no PDF)."""
import re
import src.schedule_4i_text_parser as sp

OPTS = sp.PLAN_PARSERS["410449260-001"]


def _type(heading):
    return sp._section_type(OPTS["section_types"], heading)


def test_registry_entry():
    assert OPTS["layout"] == "colon_heading_totals"
    assert OPTS["join_broken_groups"] and OPTS["totals_name_heading"] and OPTS["no_units"]
    assert sp._CHT_COLUMNS_RE.search("Identity of issuer, borrower, lessor, or similar party Ratings value Cost Current value")
    assert sp._CHT_GRAND_RE.search("Total investments $ 8,068,775,289 8,157,369,619")


def test_section_types():
    assert _type("Venture capital and limited partnerships") == "Partnership Interest"
    assert _type("Real estate and timber") == "Real Estate"
    assert _type("Hedge funds") == "Hedge Fund"
    assert _type("Value of interest in registered investment companies") == "Mutual Fund"
    assert _type("Value of interest in collective investment funds") == "Common/Collective Trust Fund"
    assert _type("Corporate debt instruments – all other") == "Bond"


def test_skip_lines():
    skip = re.compile(OPTS["skip_lines"], re.I)
    for line in ("Debt securities:", "Equity securities:", "Other investments:", "126 (Continued)",
                 "Total debt securities 6,366,004,658 6,073,214,571",
                 "Total other investments 399,118,751 478,917,583"):
        assert skip.match(line), line
    assert not skip.match("Total hedge funds 35,500,669 43,419,625")


def test_total_label_must_end_heading():
    n = sp._norm_label
    assert n("Value of interest in registered investment companies").endswith(
        n("interest in registered investment companies"))
    assert n("Corporate debt instruments – all other").endswith(n("corporate debt instruments - all other"))
    assert not n("Corporate debt instruments – all other").endswith(
        n("CAPITAL INTL SA AA3 A+ DTD 06/29/2020 2.986% 06/29/2041"))


def test_broken_group_join_only_short_last_group():
    """Only 'nnn,nn n,nnn'-shaped splits are rejoined; two whole amounts stay apart."""
    pat = r"(?<![\d,.])(\d{1,3}(?:,\d{3})*,\d{1,2}) (\d{1,2}(?:,\d{3})*)(?![\d,.])"
    join = lambda l: re.sub(pat, lambda m: m.group(1) + m.group(2)
                            if re.fullmatch(r"\d{1,3}(?:,\d{3})+", m.group(1) + m.group(2)) else m.group(0), l)
    assert join("09/30/2033 1,02 7,301 1,103,349").endswith("1,027,301 1,103,349")
    assert join("10/15/2041 516,3 70 488,747").endswith("516,370 488,747")
    assert join("09/25/2029 227 225") == "09/25/2029 227 225"
