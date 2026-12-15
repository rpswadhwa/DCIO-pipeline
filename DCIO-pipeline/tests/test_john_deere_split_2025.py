"""(2026-12-15) John Deere Savings Plans Master Trust 2025: Fidelity "Summary of Net Trust
Assets" cut into left pages (fund, shares, cost) and right pages (value, printed type)."""
import re
import src.schedule_4i_text_parser as sp

PID = "362382580-011"
OPTS = sp.PLAN_PARSERS[PID]


def test_registered_plan_only():
    assert OPTS["layout"] == "fidelity_net_trust_split"
    assert [p for p, o in sp.PLAN_PARSERS.items() if o.get("layout") == "fidelity_net_trust_split"] == [PID]
    assert OPTS["total_tolerance"] == 8_200_000


def test_page_halves():
    assert sp._FNS_LEFT_RE.search("Fund Name Share Balance 10/31/2025 Historical Cost")
    assert sp._FNS_RIGHT_RE.search("Price Total Market Value")
    m = sp._FNS_LEFT_ROW_RE.match("BTC LIFEPATH RET G 36,189,746.782 $457,745,450.39")
    assert m.group(1) == "BTC LIFEPATH RET G" and m.group(3) == "$457,745,450.39"
    m = sp._FNS_RIGHT_ROW_RE.match("$14.89 $538,941,328.05 Common Collective Trust")
    assert m.group(2) == "$538,941,328.05" and m.group(3) == "Common Collective Trust"
    m = sp._FNS_RIGHT_ROW_RE.match("($325,527.71) Other liabilities")
    assert sp._fnt_amount(m.group(2)) == -325527.71


def test_types():
    rt = OPTS["row_asset_types"]
    hit = lambda n: next((t for p, t in rt if re.search(p, n)), "")
    assert hit("INTERNATIONAL EQUITY - INTEREST IN CCT") == "Common/Collective Trust Fund"  # CIT, not printed MF
    assert hit("FID GR CO POOL CL S") == "Common/Collective Trust Fund"
    assert hit("BROKERAGELINK - FIDELITY FUND") == ""  # printed Mutual Fund wins
    assert sp._FNS_TYPES["insurance company"] == "Stable Value Fund"
    assert sp._FNS_NOT_HOLDING_NAME_RE.search("US EQUITY - OTHER RECEIVABLES")
    assert not sp._FNS_NOT_HOLDING_NAME_RE.search("US EQUITY - INTEREST BEARING CASH")
