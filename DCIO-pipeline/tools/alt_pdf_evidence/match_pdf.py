"""Cause-4 evidence matcher (2026-12-01). Read-only.
For each staged row of the 95 filings, find its printed line in the PDF (by amount,
then name words), record page, printed line and the nearest section heading above it.
usage: python -I c4match.py c4_stg.csv pdf95 c4_evidence.csv"""
import csv, re, sys, collections
import fitz

NUM = re.compile(r"\(?-?\$?\s?\d{1,3}(?:,\d{3})+(?:\.\d+)?\)?")
HEAD_ALT = re.compile(r"PARTNERSHIP|JOINT\s+VENTURE|\bLIMITED\s+PARTNERSHIPS?\b|HEDGE\s+FUND|PRIVATE\s+(EQUITY|CREDIT|DEBT|REAL\s+ASSETS?)|ALTERNATIVE\s+INVEST|103-12|ABSOLUTE\s+RETURN|VENTURE\s+CAPITAL|INVESTMENT\s+ENTIT|REAL\s+ESTATE|INFRASTRUCTURE", re.I)
HEAD_OTHER = re.compile(r"COMMON\s+STOCK|PREFERRED|CORPORATE\s+(DEBT|BONDS?)|GOVERNMENT|U\.?S\.?\s+TREASUR|COMMON/?\s*COLLECTIVE|COLLECTIVE\s+(TRUST|INVESTMENT)|MUTUAL\s+FUNDS?|REGISTERED\s+INVESTMENT|MONEY\s+MARKET|CASH\s+EQUIV|SHORT[- ]TERM|MORTGAGE|ASSET[- ]BACKED|FOREIGN\s+(EQUITY|STOCK)|EQUITY\s+SECURITIES|FIXED\s+INCOME|INSURANCE\s+COMPANY|DERIVATIV|FUTURES|OPTIONS|SWAPS", re.I)
DESC_ALT = re.compile(r"\b(LIMITED\s+PARTNERSHIP|PARTNERSHIP\s+INTEREST|L\.?P\.?\s+INTEREST|LP\s+UNITS|LLC\s+(UNITS|INTEREST|MEMBERSHIP)|JOINT\s+VENTURE|MEMBERSHIP\s+INTEREST|103-12)\b", re.I)
SEC = re.compile(r"\d+\.\d{2,3}\s?%|\bDUE\s+\d|\bMATURITY\b|\bPAR\b|\bSHARES?\b\s*[\d,]{3,}|\bCUSIP\b", re.I)
STOP = {"FUND", "FUNDS", "TRUST", "INVESTMENT", "INVESTMENTS", "THE", "AND", "LIMITED", "PARTNERSHIP", "CLASS",
        "LLC", "INC", "CORP", "COMPANY", "GLOBAL", "INTERNATIONAL", "PARTNERS", "CAPITAL", "MANAGEMENT", "SERIES", "UNITS"}

def rows(page, tol=3):
    m = page.rotation_matrix
    ws = []
    for w in page.get_text("words"):
        r = fitz.Rect(w[:4]) * m
        ws.append(((r.y0 + r.y1) / 2, r.x0, w[4]))
    ws.sort()
    out = []
    for y, x, t in ws:
        if out and abs(out[-1][0] - y) <= tol: out[-1][1].append((x, t))
        else: out.append([y, [(x, t)]])
    return [" ".join(t for _, t in sorted(r)) for _, r in out]

def val(s):
    neg = s.startswith("(") or "-" in s[:2]
    v = float(re.sub(r"[^\d.]", "", s)); return -v if neg else v

STRICT = re.compile(r"(ITEM\s*1C\(\d+\)\s*-\s*)?(INVESTMENTS?\s+IN\s+|INTERESTS?\s+IN\s+)?("
    r"(LIMITED\s+)?PARTNERSHIPS?(\s*(/|AND|&)\s*JOINT\s+VENTURES?)?(\s+INTERESTS?)?"
    r"|JOINT\s+VENTURES?(\s*(/|AND|&)\s*(LIMITED\s+)?PARTNERSHIPS?)?(\s+INTERESTS?)?"
    r"|(LIMITED\s+)?PARTNERSHIPS?\s*/\s*JOINT\s+VENTURE\s+INTERESTS?"
    r"|PRIVATE\s+EQUITY(\s+FUND)?(\s+LIMITED\s+PA\s?RTNERSHIPS|\s+SECURITIES|\s+FUNDS?|\s+INVESTMENTS?|\s+PARTNERSHIPS)?"
    r"|HEDGE\s+FUNDS?|ALTERNATIVE\s+INVESTMENTS?|INVESTMENT\s+PARTNERSHIPS?|PRIVATE\s+(CREDIT|DEBT)(\s+FUNDS?)?)")
STOPHEAD = re.compile(r"103-12|REAL\s+ESTATE|INFRASTRUCTURE", re.I)
def clean_head(s):
    t = re.sub(r"\(?\s*CONTINUED\s*\)?|[-:–]+\s*CONTINUED|VALUE\s+COST|FAIR\s+VALUE|\bCOST\b|[:/\-–]+\s*$", " ", s.upper())
    return re.sub(r"\s+", " ", t).strip(" :/-")
def heading_of(s):
    if NUM.search(s) or len(s) > 70: return None
    c = clean_head(s)
    if STRICT.fullmatch(c): return ("ALT", s.strip())
    if HEAD_OTHER.search(s) or (STOPHEAD.search(s) and len(s) < 50): return ("OTHER", s.strip())
    return None

def index_pdf(path):
    """amount(int dollars) -> list of (page, line, prev_line, heading_kind, heading_text)"""
    idx = collections.defaultdict(list)
    try: d = fitz.open(path)
    except Exception as e: return idx, f"open fail {e}"
    for i, p in enumerate(d):
        head = None  # heading resets each page start only if page has a new one; carry over
        lines = rows(p)
        for j, s in enumerate(lines):
            h = heading_of(s)
            if h: head = h; carry[0] = h; continue
            for mm in NUM.finditer(s):
                v = val(mm.group())
                if abs(v) < 10000: continue
                hh = head or carry[0]
                idx[int(round(abs(v)))].append((i + 1, s[:220], lines[j - 1][:160] if j else "", hh[0] if hh else "", hh[1] if hh else ""))
    return idx, f"{len(d)} pages"

carry = [None]

def words(n):
    return [w for w in re.findall(r"[A-Z0-9]{3,}", n.upper()) if w not in STOP]

def main(stg, pdfdir, out):
    by = collections.defaultdict(list)
    for r in csv.DictReader(open(stg, encoding="utf-8")):
        by[r["ack_id"]].append(r)
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["ack_id", "name", "amt", "asset_type", "in_alt", "in_mf", "page", "heading_kind", "heading", "desc_alt",
                    "printed_line", "prev_line", "name_score", "match"])
        for k, (ack, rs) in enumerate(sorted(by.items())):
            carry[0] = None
            idx, note = index_pdf(f"{pdfdir}/{ack}.pdf")
            print(k + 1, ack, note, len(rs), flush=True)
            for r in rs:
                try: a = float(r["amt"])
                except ValueError: continue
                if abs(a) < 10000: continue
                cands = idx.get(int(round(abs(a)))) or idx.get(int(abs(a))) or []
                ws = words(r["name"])
                best = None
                for c in cands:
                    txt = (c[1] + " " + c[2]).upper()
                    sc = sum(1 for x in ws if x in txt) / len(ws) if ws else 0
                    if best is None or sc > best[0]: best = (sc, c)
                if best is None:
                    w.writerow([ack, r["name"], a, r["asset_type"], r["in_alt"], r["in_mf"], "", "", "", "", "", "", "", "not found"]); continue
                sc, c = best
                m = "name+amount" if sc >= 0.5 else ("amount only (unique)" if len(cands) == 1 else "amount only (ambiguous)")
                da = "Y" if DESC_ALT.search(c[1] + " " + c[2]) else ""
                w.writerow([ack, r["name"], a, r["asset_type"], r["in_alt"], r["in_mf"], c[0], c[3], c[4], da, c[1], c[2], round(sc, 2), m])
    print("done")

if __name__ == "__main__":
    main(*sys.argv[1:4])
