"""(2026-12-11) ExxonMobil Pension Plan 2025 print: digits padded with overlapping space
characters ("3 ,003,462"), so the page finder reads word_lines plans the way their parser does;
"MFO PIMCO" portfolios are the plan's registered investment companies, the Northern Treasury
fund a money market fund (plan-scoped row types)."""
import re
import src.schedule_4i_text_parser as sp

PID = "135409005-001"


def _type(name):
    opts = sp.PLAN_PARSERS[PID]
    return next((t for p, t in list(opts["row_asset_types"]) + sp._FCV_ASSET_TYPES if re.search(p, name)), "")


def test_exxon_row_types():
    assert _type("MFO PIMCO LONG DURATION CREDIT BOND PORT") == "Mutual Fund"
    assert _type("MFO PIMCO ABS AND SHORT TERM INVESTMENT PORT") == "Mutual Fund"
    assert _type("MFB NORTHERN INSTL FDS TREAS PORTFOLIO PREMIER CL") == "Money Market Fund"
    assert _type("HORSLEY BRIDGE X VENTURE") == "Partnership Interest"
    for p, _ in sp.PLAN_PARSERS[PID]["row_asset_types"]:
        assert "\x08" not in p


def test_finder_reads_word_lines(monkeypatch):
    monkeypatch.setattr(sp, "_upright_text", lambda page: "")
    head = ("ExxonMobil Pension Plan\nSchedule H, line 4i - Schedule of Assets (Held at End of Year)\n"
            "SECURITY DESCRIPTION INTEREST MATURITY PAR VALUE/ COST CURRENT\n")
    from contextlib import contextmanager

    class _Page:
        def __init__(self, t):
            self.t = t

    pages = [_Page("Notes"), _Page(head + "APPLE INC COM 1.04 451 60,299 122,478"),
             _Page("ZOETIS INC COM 2.12 14 2,086 1,699\n3,003,462 9,685,335 11,728,520"), _Page("x")]

    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": pages})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)
    monkeypatch.setattr(sp, "_word_line_text", lambda page: page.t)
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2, 3]
