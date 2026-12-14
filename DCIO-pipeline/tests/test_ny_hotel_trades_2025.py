"""(2026-12-12) NY Hotel Trades 2025 prints its own bare column header and runs
words together at pdfplumber's default x_tolerance; its registry entry carries
columns_re / x_tolerance / a footer skip, scoped to this plan only."""
import re
import src.schedule_4i_text_parser as sp

OPTS = sp.PLAN_PARSERS["131764242-001"]


def test_start_heading_matches_both_years():
    assert re.match(OPTS["start_heading"], "ASSOCIATION OF NEW YORK CITY, INC. PENSION FUND", re.I)
    assert re.match(OPTS["start_heading"], "New York City, Inc. Pension Fund", re.I)


def test_columns_and_footer():
    assert re.match(OPTS["columns_re"], "(a) (b) (c) (d) (e)")
    skip = re.compile(OPTS["skip_lines"])
    assert skip.match("See Independent Auditor's Report")
    assert skip.match("* Party-in-Interest, as defined by ERISA.")
    assert not skip.match("Crescent Capital Unlevered II Partnerships N/A N/A N/A 32,033,302 29,489,338")


def test_other_typed_maturity_rate_plans_unchanged():
    others = [o for pid, o in sp.PLAN_PARSERS.items()
              if o.get("layout") == "typed_maturity_rate"
              and pid not in ("131764242-001", "956027308-002",  # DGA 2025 header (2026-12-12)
                              "360698440-300",  # Abbott-AbbVie 2025 first-page header (2026-12-12)
                              "586101602-001",  # UFCW 2025 header comma (2026-12-12)
                              "160538020-002",  # M&T 2025 header (2026-12-12)
                              "116166763-001",  # PACE 2025 header (2026-12-12)
                              "226074414-001",  # UFCW Local 1262 2025 header (2026-12-12)
                              "362114545-001",  # CNA 2025 CUSIP header (2026-12-12)
                              "591390794-002",  # JM Family 2025 header (2026-12-12)
                              "621598430-001",  # Unum 2025 header (2026-12-12)
                              "020509911-001",  # Elliot Health 2025 header (2026-12-12)
                                                     "530162882-001",  # Washington Gas 2025 (2026-12-12)
                                                         "236262789-009",  # Central PA Teamsters 2025 (2026-12-12)
                              "361326630-006")]  # Kirkland & Ellis 2011 Retirement Plan 2025 header (2026-12-14)
    assert others and not any(o.get("columns_re") or o.get("x_tolerance") for o in others)


def test_international_paper_2025_banner_title():
    # (2026-12-12) IP 2025 prints "THE INTERNATIONAL PAPER CO ..." first on every page.
    h = sp.PLAN_PARSERS["130872805-213"]["start_heading"]
    assert re.match(h, "THE INTERNATIONAL PAPER CO RETIREMENT PLAN PENSION ACCOUNT PN213 EIN 13-0872805", re.I)
    assert re.match(h, "International Paper Co Retirement Plan Pension Account", re.I)
