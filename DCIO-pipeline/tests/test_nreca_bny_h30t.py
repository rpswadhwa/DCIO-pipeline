"""(2026-12-12) NRECA 2025 (bny_h30t): page numbers no longer split a holding from its
per-account lines on the next page, and the printed $249,000 common-stock cost-subtotal
quirk is tolerated for this plan only."""
import src.schedule_4i_text_parser as sp


def test_page_number_dropped():
    text = ("FUND SHARES/PAR COST VALUE\nFLEX LNG LTD COMMON STOCK USD.1\n585.000 15,853.50 14,595.75\n109")
    body = sp._h30t_body(text)
    assert "109" not in body and body[-1].startswith("585.000")


def test_cost_tolerance_only_nreca():
    tol = {pid: o["cost_tolerance"] for pid, o in sp.PLAN_PARSERS.items()
           if o.get("layout") == "bny_h30t" and "cost_tolerance" in o}
    assert tol == {"530116145-333": 249_001.0}


def test_ric_lines_retyped():
    import re
    rt = sp.PLAN_PARSERS["530116145-333"]["row_asset_types"]
    first = lambda d: next((l for p, l in rt if re.search(p, d, re.I)), "")
    assert first("ARROWSTREET GLOBAL EQUITY ACWI CIT CLASS D") == "Common/Collective Trust Fund"
    assert first("CG INTL ALL CNTRY EQ TRST CAPITAL GROUP COMMINGLED FUND") == "Common/Collective Trust Fund"
    assert first("RUSSELL SMALL CAP (R) INDEX NL SF CL(CMM2)") == "Common/Collective Trust Fund"
    assert first("LSV INTL VALUE EQUITY FUND LP INTERNATIONAL VALUE EQUITY FD") == "Partnership Interest"
    assert first("APPLE INC COMMON STOCK") == ""
