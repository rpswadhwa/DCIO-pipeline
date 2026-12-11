"""(2026-12-11) upright_chars: Elliott's 2025 prints flag every character non-upright without
rotating the page; the typed_maturity_rate finder and parser read them as upright."""
from contextlib import contextmanager
import src.schedule_4i_text_parser as sp

PID = "853352943-001"


class _Page:
    def __init__(self, upright_text, garbled):
        self._t, self._g = upright_text, garbled
        self.chars = [{"upright": False}]

    def extract_text(self, **_):
        return self._t if all(c["upright"] for c in self.chars) else self._g


def test_registry_flags_both_plans():
    for pid in ("853352943-001", "853352943-002"):
        assert sp.PLAN_PARSERS[pid]["upright_chars"] is True


def test_finder_reads_chars_upright(monkeypatch):
    text = ("Elliott Money Purchase Pension Plan\nSchedule H, Line 4i - Schedule of Assets (Held at End of Year)\n"
            "(a) Lessor or Similar Party Collateral, Par or Maturity Value Cost Value\nCash\n"
            "Wells Fargo Bank Contribution Account $ 16,290,670 $ 16,290,670\n"
            "Total assets held at end of year $ 206,709,051 $ 510,106,213\n")
    pages = [_Page("Notes", "Notes"), _Page(text, "n a l P n o i s n e P")]

    @contextmanager
    def fake_open(_):
        yield type("D", (), {"pages": pages})()
    monkeypatch.setattr(sp.pdfplumber, "open", fake_open)
    monkeypatch.setattr(sp, "_decode_calibri_cids", lambda p: p)
    monkeypatch.setattr(sp, "_upright_text", lambda p: p.extract_text())
    opts = sp.PLAN_PARSERS[PID]
    assert sp.find_schedule_4i_pages("x/ACK.pdf", opts["start_heading"], opts["layout"]) == [2]


def test_header_with_a_prefix_matches():
    assert sp._TMR_COLUMNS_RE.match("(a) Lessor or Similar Party Collateral, Par or Maturity Value Cost Value")
