"""(2026-12-14) Lockheed Martin Corporation Master Retirement Trust 2025
(sch_h_category): every row prints its Schedule H category before share/par,
cost and value; from p.204 a second account uses its own mixed-case categories.
No section or grand total, so footers must be skipped and every line must read."""
import re
import src.schedule_4i_text_parser as sp

PID = "223546821-001"
OPTS = sp.PLAN_PARSERS[PID]


def test_header_and_heading():
    assert sp._SHC_COLUMNS_RE.search(
        "(a) (c) Description of investment including maturity date, rate of interest, collateral, par, or "
        "maturity value Asset category Share/Par (d) Cost (e) Current value")
    assert re.search(OPTS["start_heading"],
                     "Lockheed Martin Corporation Master Retirement Trust Schedule H, Line 4i - Schedule of Assets")


def test_footers_skipped():
    skip = re.compile(OPTS["skip_lines"])
    assert skip.match("Page 4 of 161")
    assert skip.match("* Party in interest for which a statutory exemption exists")
    assert not skip.match("PAGE AMERICA LP PARTNERSHIP/JOINT VENTURE INTEREST 1.0000 2.00 3.00")


def test_categories_plan_only():
    cats = OPTS["categories"]
    assert cats["PARTNERSHIP/JOINT VENTURE INTEREST"] == "Partnership Interest"
    assert cats["COMMON/COLLECTIVE TRUST"] == "Common/Collective Trust Fund"
    assert cats["OTHER INVESTMENTS"] == "Other Investments"  # never guessed MF downstream
    assert cats["CFD Synthetic Equity"] == "Derivative"
    assert OPTS["no_grand_total"] is True
    (pat, label), = OPTS["row_type_overrides"]
    assert label == "Common Stock" and re.search(pat, "ALEXANDRIA REAL ESTATE EQUITIE")
