"""(2026-12-12) Factory Mutual 2025 prints "exchange traded" unhyphenated and its partnership
cost subtotal and grand total in full; the 2024 erratum and clipped-digit handling still apply
only when the printed figure doesn't tie as printed."""
import re
import src.schedule_4i_text_parser as sp

OPTS = sp.PLAN_PARSERS["050316605-001"]


def test_mf_heading_both_spellings():
    for h in ("Mutual funds and exchange-traded funds", "Mutual funds and exchange traded funds"):
        assert re.match(OPTS["headings"], h, re.I)
        assert next(l for p, l in OPTS["heading_asset_types"] if re.match(p, h, re.I)) == "Mutual Fund"
