"""(2026-12-04) soi_revalued_cost reads BNY M1102E reports whose fonts have no
ToUnicode map (Dominion 2025): glyph ids are ASCII less 29, as in Highmark's
gain_loss_totals report. Plain-text pages read exactly as before."""
from src.schedule_4i_text_parser import _page_text


class _Page:
    def __init__(self, texts):
        self.chars = [{"text": t, "upright": True, "matrix": (1, 0, 0, 1, 0, 0)} for t in texts]

    def extract_text(self, x_tolerance=3):
        return "".join(c["text"] for c in self.chars)


def _cids(s):
    return [f"(cid:{ord(ch) - 29})" if ch != " " else " " for ch in s]


def test_offset_cids_decoded():
    assert _page_text(_Page(_cids("INTEREST-BEARING CASH")), "soi_revalued_cost") == "INTEREST-BEARING CASH"


def test_plain_text_unchanged():
    assert _page_text(_Page(list("TOTAL OTHER 1.00")), "soi_revalued_cost") == "TOTAL OTHER 1.00"


def test_space_glyph_restored():
    assert _page_text(_Page(["A", "\x03", "B"]), "soi_revalued_cost") == "A B"
