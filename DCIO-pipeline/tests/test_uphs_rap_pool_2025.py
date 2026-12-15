"""(2026-12-14) UPHS RAP Pool 2025: State Street's Schedule H 4i with the
category after each name and no grand total. Parvus European LLL/MMM, HCIF
Offshore and Biotechnology Value II are retyped Hedge Fund for this plan only
(user-approved); the long-only funds and real stocks keep "Common Stock"."""
import re
import src.schedule_4i_text_parser as sp
import src.post_extract_validator as pev

OPTS = sp.PLAN_PARSERS["043574136-051"]


def _override(title):
    return next((t for p, t in OPTS["row_type_overrides"] if re.search(p, title, re.I)), None)


def test_registry_entry():
    assert OPTS["layout"] == "sch_h_category" and OPTS["no_grand_total"]
    assert re.match(OPTS["start_heading"], "Plan Name: UPHS RAP Pool")
    assert sp._SHC_COLUMNS_RE.match("Description Date")


def test_hedge_fund_retype_is_name_specific():
    for t in ("PARVUS EUR LLL 3A JAN 2020 3YR", "PARVUS EUR MMM 3A SEP 2020 4YR",
              "HCIF OFFSHORE LP", "BIOTECHNOLOGY VALUE II DC SIDE"):
        assert _override(t) == "Hedge Fund", t
    for t in ("DURABLE CAPITAL ONSHORE FUND", "ICHIGO JAPAN FUND B 10NP2016", "KINGSWAY FD FRONTIER CONSUMER",
              "DECCAN VALUE INST BPI CL B LP", "VELT PARTNERS FD LLC SUB CL 4", "THE SPRUCE HOUSE HOLDING CO",
              "AMANSA FEEDER LTD CLS C3", "STOCKBRIDGE FUND LP", "JDE PEET S NV", "KRISPY KREME INC",
              "SAMSARA INC CL A"):
        assert _override(t) is None, t


def test_only_uphs_uses_plan_only_options():
    assert sorted(pid for pid, o in sp.PLAN_PARSERS.items() if o.get("row_type_overrides")) == ["043574136-051",
                                                                           "223546821-001",  # Lockheed short sale (2026-12-14)
                                                                           "367045728-018",  # Union Pacific Rialto LP (2026-12-14)
                                                                           "521058013-001"]  # Heating Piping JPMCB SSPF (2026-12-14)
    assert [pid for pid, o in sp.PLAN_PARSERS.items()
            if o.get("layout") == "sch_h_category" and o.get("no_grand_total")] == ["043574136-051",
                                                                          "223546821-001"]  # Lockheed (2026-12-14)


def test_hedge_fund_routes_to_alternatives():
    assert pev.ALT_ROUTED_ASSET_TYPES["hedge fund"] == "Hedge Fund"
