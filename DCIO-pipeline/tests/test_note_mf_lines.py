"""Note line naming a group as mutual funds types those rows MF (2026-12-10, WashU 2025)."""
from src.statement_headings import fit_note_mf_lines, note_mf_lines

WASHU_P17 = """2025
Level 1 Level 2 Level 3 Balance 12/31/2025
TIAA Traditional Annuity $ $ $ 1,401,786,367 $ 1 ,401,786,367
TIAA-CREF Self-Directed Account 79,584,049 79,584,049
CREF Mutual Funds 1,348,324,060 1,348,324,060
Nuveen Mutual Funds 442,390,854 442,390,854
Vanguard Mutual Funds 4,433,841,998 4,433,841,998
Other Mutual Funds 340,171,595 340,171,595
Money Market Funds 104,251,217 61,378,577 165,629,794
2024
CREF Mutual Funds 1,258,232,240 1 ,258,232,240"""

CREF = [("CREF Core Bond R3", 35589959), ("CREF Global Equities R3", 179949292),
        ("CREF Global Equities R4", 75967692), ("CREF Growth R3", 171029634),
        ("CREF Inflation-Linked Bond R3", 23855110), ("CREF Money Market R3", 42304893),
        ("CREF Money Market R4", 19073684), ("CREF Responsible Balanced R3", 83059827),
        ("CREF Responsible Balanced R4", 19873113), ("CREF S&P 500 Index R3", 83515162),
        ("CREF Total Global Stock R3", 616250381), ("CREF Total Global Stock R4", 59233893)]


def _rows():
    rows = [{"issuer_name": n, "investment_description": "College Retirement Equities Fund variable annuities",
             "asset_type": "Variable Annuity Contract", "current_value": str(v)} for n, v in CREF]
    rows += [{"issuer_name": "TIAA TRADITIONAL", "investment_description": "TIAA fixed annuity contracts",
              "asset_type": "Group Annuity Contract", "current_value": "1442451241"},
             {"issuer_name": "TIAA-CREF Self Directed Acct", "investment_description": "TIAA Brokerage Account",
              "asset_type": "Self-Directed Brokerage Account", "current_value": "79584049"},
             {"issuer_name": "Nuveen Internatl Eq Idx R6", "investment_description": "Nuveen mutual funds",
              "asset_type": "Mutual Fund", "current_value": "382127494"}]
    return rows


def test_note_lines_read():
    lines = note_mf_lines([(17, WASHU_P17, 1)])
    labels = {" ".join(w) for w, *_ in lines}
    assert "CREF" in labels and "Nuveen" in labels and "Vanguard" in labels
    assert "Other" not in labels                      # generic label never names rows
    assert ("CREF", 1348324060.0) in {(" ".join(w), v) for w, v, *_ in lines}


def test_washu_cref_typed_mf_money_market_stays():
    rows = _rows()
    out = fit_note_mf_lines(rows, note_mf_lines([(17, WASHU_P17, 1)]))
    assert len(out) == 10
    assert abs(sum(float(r["current_value"]) for r, *_ in out) - 1348324060) <= 11   # printed rows round
    by = {r["issuer_name"]: r["asset_type"] for r in rows}
    assert by["CREF Growth R3"] == "Mutual Fund"
    assert by["CREF Money Market R3"] == "Variable Annuity Contract"
    assert by["TIAA TRADITIONAL"] == "Group Annuity Contract"
    assert by["TIAA-CREF Self Directed Acct"] == "Self-Directed Brokerage Account"


def test_no_exact_match_changes_nothing():
    rows = _rows()
    rows[0]["current_value"] = "35000000"            # off by $589,959
    assert fit_note_mf_lines(rows, note_mf_lines([(17, WASHU_P17, 1)])) == []
    assert all(r["asset_type"] != "Mutual Fund" for r in rows if r["issuer_name"].startswith("CREF"))


def test_no_note_line_changes_nothing():
    rows = _rows()
    assert fit_note_mf_lines(rows, note_mf_lines([(5, "CREF variable annuities $ 1,578,420,463", 1)])) == []
