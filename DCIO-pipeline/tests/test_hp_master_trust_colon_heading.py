"""(2026-12-12) HP Inc. Master Trust 2025 (colon_heading_totals, plan-only options):
caps headings, leading security ids, split small amounts, cents rows, value-only
adjustment lines, a value-only section, and no grand total."""
import pdfplumber
import src.schedule_4i_text_parser as sp

PID = "941081436-124"
HEAD = """HP INC. MASTER TRUST
EIN: 941081436 PLAN NUMBER: 124
SCHEDULE H, LINE 4i - SCHEDULE OF ASSETS (HELD AT END OF YEAR)
* Party-in-interest (c ) Description of Investment, Including
(b) Identity of Issue, Borrower, Maturity Date, Rate of Interest, (e ) CURRENT
(a) SECURITY ID Lessor, or Similar Party Collateral, and Par or Matuity Value (d) COST VALUE
"""
P1 = HEAD + """INTEREST-BEARING CASH
999782683 CASH COLLATERAL HELD AT MORGAN STANLEY FUTURES 2,808,000 2,808,000
96130AB31 WESTPAC BKG CORP NY INST C/D 4.390% 03/11/2026 DD 06/11/25 46,662 551,125.78
TOTAL INTEREST-BEARING CASH 2,854,662 3,359,126
U. S. GOVERNMENT SECURITIES:
3128CUPC4 FHLMC POOL #G3-0419 5.000% 11/01/2028 DD 11/01/08 4 20 3 85
912810TJ7 U S TREASURY BOND 3.000% 08/15/2052 DD 08/15/22 1,068,173 949,580
TOTAL U. S. GOVERNMENT SECURITIES: 1,068,593 949,965
CORPORATE STOCK - COMMON
123456789 ACME CORP COM 1,000 2,000
TOTAL CORPORATE STOCK - COMMON 1,000 2,000
* Party-in-interest
"""
P2 = HEAD + """OTHER INVESTMENTS
NA9QU19D5 CREDIT DEFAULT SWAPS CDS SP UL SOFTBANK GROUP CORP - 7 1
Other Investments Adjustments [H07.00 tab a] 10,723
TOTAL OTHER INVESTMENTS 999,999 10,794
LIMITED PARTNERSHIPS/VENTURE CAPITAL:
999191125 SIGMA PARTNERS 8 LP 7,557,449 11,844,232
AJE 3 (A04.0) - Partnership Adjustments [H10.00 tab 1] (1,800,272)
TOTAL LIMITED PARTNERSHIPS/VENTURE CAPITAL: 7,557,449 10,043,960
COMMON/COLLECTIVE TRUST
999680010 ACWI EX-US SUPERFUND 2102463.97 3,675,822
TOTAL COMMON/COLLECTIVE TRUST 2,102,464 3,675,822
103-12 investment entities
99VVBZ4F4 EMERGING MARKETS INDEX SL SF CL II (ZVQR2) 54197291.39 59,886,253
REGISTERED INVESTMENT COMPANIES
256206202 DODGE & COX GLOBAL STOCK-I 25618704.23 31,368,406
TOTAL REGISTERED INVESTMENT COMPANIES 25,618,704 31,368,406
TOTAL DFE INVESTMENTS 81,918,459 94,930,481
* Party-in-interest
"""


class _Page:
    def __init__(self, text):
        self._text = text

    def extract_text(self, **_):
        return self._text


class _Pdf:
    def __init__(self, texts):
        self.pages = [_Page(t) for t in texts]

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _run(monkeypatch, texts):
    monkeypatch.setattr(pdfplumber, "open", lambda *_a, **_k: _Pdf(texts))
    monkeypatch.setattr(sp, "_drop_overlapping_spaces", lambda page: page)
    o = sp.PLAN_PARSERS[PID]
    pages = sp.find_schedule_4i_pages("x.pdf", o["start_heading"], o["layout"])
    return pages, sp.parse_schedule_4i_pages("x.pdf", pages, o["layout"], plan_id=PID)


def test_ties_and_types(monkeypatch):
    pages, r = _run(monkeypatch, ["HP INC. MASTER TRUST\nSCHEDULE H, LINE 4j\n", P1, P2, "Schedule MB\n"])
    assert pages == [2, 3]
    assert r["unparsed"] == []
    assert all(s["reconciled"] for s in r["sections"]), r["sections"]
    assert r["grand_reconciled"] is None and sp.is_trustworthy(r)
    rows = [x for p in r["pages"] for x in p["mapped_rows"]]
    by = {}
    for x in rows:
        by[x["asset_type"]] = by.get(x["asset_type"], 0) + float(x["current_value"])
    assert by["Partnership Interest"] == 11_844_232 - 1_800_272
    assert by["Mutual Fund"] == 31_368_406
    assert by["103-12 Investment Entity"] == 59_886_253
    sigma = next(x for x in rows if x["investment_description"] == "SIGMA PARTNERS 8 LP")
    assert sigma["asset_identifier"] == "999191125"
    pool = next(x for x in rows if x["asset_identifier"] == "3128CUPC4")
    assert float(pool["cost"]) == 420 and float(pool["current_value"]) == 385


def test_options_plan_only():
    for key in ("split_small_amounts", "value_only_lines", "row_id_re", "totals_two_amounts",
                "no_grand", "value_only_sections"):
        assert [pid for pid, o in sp.PLAN_PARSERS.items() if key in o] == [PID], key


def test_dropped_row_fails(monkeypatch):
    p2 = P2.replace("999191125 SIGMA PARTNERS 8 LP 7,557,449 11,844,232\n", "")
    _, r = _run(monkeypatch, [P1, p2])
    assert not sp.is_trustworthy(r)
