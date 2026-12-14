"""(2026-12-14) User-approved alt-table clean-up: listed REIT / RE-securities
funds, RE index funds, MF share classes and Empower model portfolios leave the
alt table; private RE secondaries/dislocation/non-traded REITs stay. TIAA Real
Estate stays, sub-classed "Daily-valued real estate account (TIAA)". RTX and
John Hancock's "REAL ESTATE INV TRST" issuer label skips the name passes."""
import re
import src.post_extract_validator as pev


def _public(name):
    n = re.sub(r"\s+", " ", name.lower())
    return bool(re.search(pev.ALT_PUBLIC_FUND_REGEX, n)) and not re.search(pev.ALT_PUBLIC_FUND_PRIVATE_REGEX, n)


def test_public_funds_leave():
    for n in ("Cohen & Steers Real Estate Securities Fund", "Vanguard Real Estate Index Admiral",
              "DFA Real Estate Securities Portfolio", "Developed Real Estate Index Non-Lendable Fund F",
              "Empower Moderate Model"):
        assert _public(n), n


def test_private_real_estate_stays():
    for n in ("NB Real Estate Secondary Opportunities", "Partners Group Real Estate Secondary 2017",
              "PTNRS GR RE SEC OPCO", "KKR Real Estate Securities Dislocation", "CF Starwood REIT class I shares",
              "TIAA Real Estate Account", "Blackstone Real Estate Partners IX L.P."):
        assert not _public(n), n


def test_tiaa_subclass():
    rx = re.compile(pev.ALT_TIAA_RE_REGEX)
    assert rx.search("tiaa real estate account") and rx.search("real estate account")
    assert not rx.search("blackstone real estate partners")
    assert pev.ALT_TIAA_RE_SUBCLASS == "Daily-valued real estate account (TIAA)"
    sql = pev._alt_tiaa_subclass_update_sql("db", "plan_alternatives_history", ["A1"])
    assert "UPDATE" in sql.upper() and "'A1'" in sql


def test_reit_issuer_skip_is_plan_only():
    for pid in ("132950148-001", "383261832-003"):
        assert re.search(pev.ALT_SKIP_NAME_PLANS[pid], "real estate inv trst")
