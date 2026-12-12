"""(2026-12-12) New Ships, Inc. Pension Master Trust: BNY composite (bny_h30t). Two CITs
print under other headings; plan-scoped row_asset_types sends them to the CIT table.
No other bny_h30t plan carries row_asset_types."""
import re
import src.schedule_4i_text_parser as sp

OPTS = sp.PLAN_PARSERS["273776787-100"]


def _type(desc):
    return next((label for p, label in OPTS["row_asset_types"] if re.search(p, desc, re.I)), None)


def test_new_ships_cits():
    assert _type("552992935 JPM STRATEGIC PROPRT JPMCB COMMINGLED FUND") == "Common/Collective Trust Fund"
    assert _type("WTC CIF II MULTI SEC CREDIT II WTC CIF II MULTI SEC CREDIT I") == "Common/Collective Trust Fund"
    for name in ("APOLLO INVESTMENT FUND X, LP", "CARLYLE PROPERTY INV LP", "VANECK VIETNAM ETF VANECK VIETNAM ETF"):
        assert _type(name) is None


def test_only_new_ships_bny_h30t_has_row_types():
    # NRECA added its own plan-scoped row types 2026-12-12.
    assert sorted(k for k, o in sp.PLAN_PARSERS.items()
                  if o.get("layout") == "bny_h30t" and o.get("row_asset_types")) == ["273776787-100", "530116145-333"]
