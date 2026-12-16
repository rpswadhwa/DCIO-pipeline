"""(2026-12-15) Deloitte LLP Master Pension Trust 2025 (untyped_name_map): the 4i prints no
types ("[*] <name> $ <cost> <value>"), so rows are typed by name, plan-only. User chose names
over certified MF: State Street / Goldman pooled funds stay CIT."""
import re
import src.schedule_4i_text_parser as sp

PID = "276445994-005"
OPTS = sp.PLAN_PARSERS[PID]


def typ(name):
    return next((t for p, t in OPTS["name_types"] if re.search(p, name)), "")


def test_amounts():
    assert sp._unm_amounts("127,435,862 1 14,045,475") == (127435862.0, 114045475.0)
    assert sp._unm_amounts("( 1,722) ( 1,722)") == (-1722.0, -1722.0)
    assert sp._unm_amounts("- 425,903") == (0.0, 425903.0)
    assert sp._unm_amounts("(283,194) -") == (-283194.0, 0.0)
    assert sp._unm_amounts("1,000 2,000 3,000") is None
    g = re.match(OPTS["grand_re"], "Total Investments $ 7,083,575,371 $ 8,601,179,496")
    assert g and g.group(1) == "8,601,179,496"


def test_name_types_plan_only():
    assert OPTS["layout"] == "untyped_name_map"
    assert typ("UNITED STATES ZERO 08/31") == "Bond"
    assert typ("UNITED 0.625% 05/30") == "Bond"
    assert typ("TENNESSEE 5.88% 04/36") == "Bond"
    assert typ("OIS SOFR /3% USD0327") == "Derivative"
    assert typ("CDI CDX.NA 1 USD0627") == "Derivative"
    assert typ("KING STREET CAPITAL LTD") == "Hedge Fund"
    assert typ("JP Morgan Chase ALEUTIAN FUND LTD") == "Hedge Fund"
    assert typ("PIMCO FDS LONG DUR CP BD") == "Mutual Fund"
    assert typ("AMG GW&K SMALL CAP CORE") == "Mutual Fund"
    assert typ("CAUSEWAY INTERNATIONAL") == "Common/Collective Trust Fund"  # Schedule D says CIT
    assert typ("PRUDENTIAL LONG DURATION") == "Common/Collective Trust Fund"
    assert typ("INVESCO INTERNATIONAL") == "Common/Collective Trust Fund"
    assert typ("STATE STREET MSCI WORLD") == "Common/Collective Trust Fund"
    assert typ("GOLDMAN SACHS COLLECTIVE") == "Common/Collective Trust Fund"
    assert typ("IR&M CORE BOND FUND II") == "Common/Collective Trust Fund"
    assert typ("SOME NEW MANAGER LP") == ""  # unknown -> parser returns None, never blank type
