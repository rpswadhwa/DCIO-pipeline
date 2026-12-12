"""(2026-12-12) US Steel 2025: swap lines in "Other Securities" carry a contract id where
an amount would be and print no cost or value; the plan's skip_lines drops both lines."""
import re
import src.schedule_4i_text_parser as sp


def _skip():
    return re.compile(sp.PLAN_PARSERS["251897152-001"]["skip_lines"], re.I)


def test_swap_lines_dropped():
    s = _skip()
    assert s.match("VAR SWP BNPAGB22 12/11/2026 USD P BNPIMAD5/R 5.25 500028474")
    assert s.match("SEDOL: 9N66ARU 300,000 — —")


def test_priced_rows_kept():
    s = _skip()
    assert not s.match("SEDOL: 9N66ARU 300,000 299,000 301,000")
    assert not s.match("^ VSP III SUB I, LP CUSIP: 994TAU990 16,142,845 16,142,845 19,507,754")
    assert not s.match("Total $ 96,196,741 $ 97,800,006")
