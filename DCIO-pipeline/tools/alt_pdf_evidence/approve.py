"""Builds the user-approved override list (2026-12-01).
ROUTE + HOLD (PDF heading evidence) and REVIEW rows whose fund name says L.P./Partnership.
usage: python -I c4approve.py out.csv"""
import csv, re, sys, collections
sys.stdout.reconfigure(encoding="utf-8", errors="replace")
LP = re.compile(r"\bL\.?\s?P\.?\b|PARTNERSHIP|\bLP\d|L\.P\.", re.I)
BONDISH = re.compile(r"UNSECURED|\bSENIOR\b|\bSR\b|\b\d\d/\d\d\b|\b\d+\.\d+\b(?!,)|\bNOTES?\b|\bBONDS?\b|\bREIT\b|COMMON|\bSHS\b", re.I)
GENERIC = {"ACCOUNT", "NO", "NA", "N/A", "PARTNERSHIP", "PARTNERSHIPS", "LIMITED", "INTEREST", "INTERESTS", "FUND", "FUNDS",
           "LP", "L", "P", "LLC", "LTD", "THE", "AND", "OF", "JOINT", "VENTURE", "VENTURES", "INVESTMENT", "INVESTMENTS", "UNITS", "CLASS"}
OFFSHORE = re.compile(r"OFFSHORE|CAYMAN|\bLTD\b|\bSPC\b|\bBVI\b|INTERNATIONAL\s+FUND\s+LTD", re.I)
HEDGEISH = re.compile(r"HEDGE|OFFSHORE|MASTER\s+FUND|MULTI-?STRAT|ABSOLUTE\s+RETURN|GLOBAL\s+MACRO|\bMACRO\b", re.I)

stg = collections.defaultdict(list)
for r in csv.DictReader(open("c4_stg.csv", encoding="utf-8")):
    try: stg[(r["ack_id"], r["name"], round(float(r["amt"])))].append(r)
    except ValueError: pass

def generic(n):
    toks = [t for t in re.findall(r"[A-Z0-9/]+", n.upper()) if t not in GENERIC and not t.isdigit()]
    return not toks

keep, drop = [], collections.Counter()
for p in csv.DictReader(open("c4_proposed.csv", encoding="utf-8")):
    d = p["decision"]
    if d == "REVIEW":
        if not (LP.search(p["fund"]) or LP.search(p["printed_line"])): drop["review: no L.P. in name"] += 1; continue
        if BONDISH.search(p["fund"]): drop["review: bond/stock words in name"] += 1; continue
        method, conf, mrr = "manual:lp_name_20261201", "MEDIUM", "true"
    else:
        method, conf, mrr = "manual:pdf_heading_evidence_20261201", "HIGH", "false"
    if generic(p["fund"]): drop[d.lower() + ": generic name (would match other plans)"] += 1; continue
    srcs = stg.get((p["ack_id"], p["fund"], int(p["amount"])))
    if not srcs: drop["no staging key"] += 1; continue
    s = srcs[0]
    n = p["fund"]
    at = ("Private Fund - LP" if LP.search(n) else "Private Fund - LLC" if re.search(r"\bLLC\b", n, re.I)
          else "Offshore Private Fund" if OFFSHORE.search(n) else "Unknown")
    sub = "Hedge Fund" if (HEDGEISH.search(n) or "HEDGE" in p["evidence"].upper()) else "Private Investments"
    keep.append(dict(decision=d, ack_id=p["ack_id"], raw_entity_name=s["name"], raw_sponsor_name=s["sponsor"],
                     plan_investment_amt=p["amount"], asset_type=at, asset_sub_class=sub, asset_class="Alternatives",
                     classification_confidence=conf, classification_method=method, manual_review_required=mrr,
                     validation_status=s["vstatus"], staged_as=p["staged_as"], also_in_mf=p["also_in_mf"],
                     page=p["page"], evidence=p["evidence"], printed_line=p["printed_line"]))

# one override row per (entity, sponsor) key: the router matches by value
seen, uniq = set(), []
for k in keep:
    key = (k["raw_entity_name"].strip().lower(), (k["raw_sponsor_name"] or "").strip().lower())
    if key in seen: continue
    seen.add(key); uniq.append(k)
with open(sys.argv[1], "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(keep[0])); w.writeheader(); w.writerows(keep)
t = collections.defaultdict(lambda: [0, 0])
for k in keep: t[k["decision"]][0] += 1; t[k["decision"]][1] += int(k["plan_investment_amt"])
print({k: (v[0], round(v[1] / 1e9, 2)) for k, v in t.items()}, "unique keys", len(uniq))
print(dict(drop))
print(collections.Counter((k["asset_type"], k["asset_sub_class"]) for k in keep).most_common())
