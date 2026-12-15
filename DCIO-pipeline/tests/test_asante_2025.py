"""(2026-12-15) Asante 403(B) Plan 2025 (colon_dash_value, plan-only): tilted characters read
upright; "<Heading>:" over "[*] <issuer> <description> - [$] <value>" rows, checked against the
Statement of Net Assets investments line."""
import re
import src.schedule_4i_text_parser as sp

PID = "930223960-002"
OPTS = sp.PLAN_PARSERS[PID]


def test_plan_only_layout():
    assert [k for k, v in sp.PLAN_PARSERS.items() if v.get("layout") == "colon_dash_value"] == [PID]
    assert OPTS["grand_value"] == 879_502_688


def test_rows_and_headings():
    m = sp._CDV_ROW_RE.match("Vanguard Vanguard Target Retirement 2045 - $ 87,247,968")
    assert m.group(2) == "Vanguard Vanguard Target Retirement 2045" and m.group(3) == "87,247,968"
    m = sp._CDV_ROW_RE.match("* Fidelity Fidelity Government Money Market Fund Class K6 - 30,409,945")
    assert m.group(1) and m.group(3) == "30,409,945"
    assert sp._CDV_HEADING_RE.match("Registered Investment Companies:").group(1) == "Registered Investment Companies"
    assert re.search(OPTS["skip_sections"], "NotesReceivable from Participants")


def test_types():
    sec = dict(OPTS["section_asset_types"])
    assert sec[r"^Registered Investment Companies$"] == "Mutual Fund"
    (pat, label), = OPTS["row_asset_types"]
    assert label == "Money Market Fund" and re.search(pat, "Fidelity Government Money Market Fund Class K6")
    assert all(t for _, t in OPTS["section_asset_types"])  # never blank
