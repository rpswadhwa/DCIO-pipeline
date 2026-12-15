"""(2026-12-15) Cigna Pension Plan 2025: bond-typed notes whose names carry alt words
(private credit, PRISA, infrastructure) never route to alt; the plan's real funds do."""
import re
import src.post_extract_validator as pev

RX = pev.ALT_SKIP_NAME_PLANS["061059331-006"]


def test_bond_notes_skipped():
    for n in ("blackrock private credit fund", "fidelity private credit fund s", "blackstone private credit fund",
              "prisa lhc llc series a senior", "prisa lhc llc series b senior", "prisa lhc llc series j senior",
              "apa infrastructure ltd series", "arc infrastructure wa pty ltd", "newcastle coal infra. grp. ltd"):
        assert re.search(RX, n), n


def test_real_alts_kept():
    for n in ("prisa iii lp", "blackstone property prtnrs lp", "strategic partner infra iii lp",
              "greystar growth and inc fund", "aea investors fund vi lp"):
        assert not re.search(RX, n), n
