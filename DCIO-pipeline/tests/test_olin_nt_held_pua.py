"""(2026-12-12) Olin Pension Plans Master Retirement Trust 2025 (nt_held_regions): every
character drawn as U+F020-U+F0FF, decoded by its low byte; no grand total."""
import pdfplumber
import src.schedule_4i_text_parser as sp

PID = "061230425-151"


def _pua(text):
    return "".join(ch if ch == "\n" else chr(0xF000 + ord(ch)) for ch in text)


HEAD = """Olin Pension Plans Master Retirement Trust
5500 Account number OLNMRT
EIN: 06-1230425 PN: 151
Page {n} of 2
uAssets held for Investment Purposes
Security Description / Asset ID Shares/Par Value Cost Current Value
"""
P1 = HEAD.format(n=1) + """Partnership/Joint Venture Interests
United States - USD
EGERTON INVESTMENT PARTNERS   CUSIP : 999ABC123 1.000 10,000,000.00 15,293,829.00
TCW DIRECT LENDING VII LLC   CUSIP : 999ABD124 1.000 4,000,000.00 3,998,217.00
Total United States - USD 14,000,000.00 19,292,046.00
Total Partnership/Joint Venture Interests 14,000,000.00 19,292,046.00
"""
P2 = HEAD.format(n=2) + """Value of Interest in Registered Investment Companies
United States - USD
MFC ISHARES TR RUSSELL 2000 VALUE ETF   CUSIP : 464287630 1,168.000 191,390.73 211,653.28
Total United States - USD 191,390.73 211,653.28
Total Value of Interest in Registered Investment Companies 191,390.73 211,653.28
Northern Trust
"""


class _Page:
    def __init__(self, text):
        self._text = text
        self.chars = []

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
    o = sp.PLAN_PARSERS[PID]
    pages = sp.find_schedule_4i_pages("x.pdf", o["start_heading"], o["layout"])
    return pages, sp.parse_schedule_4i_pages("x.pdf", pages, o["layout"], plan_id=PID)


def test_pua_pages_tie(monkeypatch):
    pages, r = _run(monkeypatch, ["Form 5500\n", _pua(P1), _pua(P2)])
    assert pages == [2, 3]
    assert sp.is_trustworthy(r) and all(s["reconciled"] for s in r["sections"])
    rows = {x["investment_description"]: x for p in r["pages"] for x in p["mapped_rows"]}
    assert rows["EGERTON INVESTMENT PARTNERS"]["asset_type"] == "Partnership Interest"
    assert float(rows["TCW DIRECT LENDING VII LLC"]["current_value"]) == 3_998_217


def test_plain_text_left_alone():
    assert sp._decode_pua_f0("ACME \uf0b7 CORP 1,000.00") == "ACME \uf0b7 CORP 1,000.00"


def test_dropped_row_fails(monkeypatch):
    p1 = P1.replace("EGERTON INVESTMENT PARTNERS   CUSIP : 999ABC123 1.000 10,000,000.00 15,293,829.00\n", "")
    _, r = _run(monkeypatch, [_pua(p1), _pua(P2)])
    assert not sp.is_trustworthy(r)
