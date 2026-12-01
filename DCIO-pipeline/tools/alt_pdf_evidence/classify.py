"""Cause-4 decision step (2026-12-01). Read-only. usage: python -I c4class.py"""
import csv, re, collections, sys
sys.stdout.reconfigure(encoding="utf-8", errors="replace")
SECLIKE = re.compile(r"\d+\.\d{2,4}\s?%|\bVAR\b|COMMON\s+STOCK|\bSHARES\b|TREASUR|GOVERNMENT|GOVT|CASH\s+RESERVE|MONEY\s+MARKET|INTEREST\s+BEARING\s+CASH|COLLECTIVE|\bCIT\b|INDEX\s+FUND|NON[- ]?LENDING|\bETF\b|\bADR\b|MUTUAL\s+FUND|PREFERRED|\bBONDS?\b|ZERO\s+COUPON|\bNOTES?\b|\bDUE\s+\d|FUTURES?\b|\bTRS\b|SWAPS?\b|\bOPTIONS?\b|FORWARDS?\b|\bEXP\b|SOFR|\bCALL\b|\bPUT\b|\bBPS\b|\bCD[SX]\b|CDX\.|ITRAXX|\b(19|20)\d\d\s+(JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)\b", re.I)
LPNAME = re.compile(r"\bL\.?\s?P\.?\b|PARTNERS|PARTNERSHIP|OFFSHORE|FEEDER|CO-?INVEST|\bFUND\s+(I{1,3}|IV|V|VI{0,3}|IX|X{1,3})\b|\bLLC\b|\bLTD\b", re.I)

gap = {r["ack_id"]: r for r in csv.DictReader(open("jv_gap_where.csv", encoding="utf-8")) if r["cause"].startswith("4")}
rows = list(csv.DictReader(open("c4_evidence.csv", encoding="utf-8")))
out = []
for r in rows:
    if r["in_alt"] == "1": continue
    a = float(r["amt"])
    text = r["name"] + " " + r["printed_line"]
    good = r["match"] in ("name+amount", "amount only (unique)")
    sec = bool(SECLIKE.search(text))
    if good and not sec and a > 0 and (r["heading_kind"] == "ALT" or r["desc_alt"] == "Y"):
        why = ("under heading: " + r["heading"]) if r["heading_kind"] == "ALT" else "line says partnership/LP interest"
        d = "ROUTE"
    elif LPNAME.search(r["name"]) and not sec and a >= 1e6:
        d = "REVIEW"
        why = {"not found": "not found in PDF text", "": ""}.get(r["match"], "") or (
            "found p" + r["page"] + " under '" + (r["heading"] or "no heading") + "'")
    else:
        continue
    out.append(dict(decision=d, plan=gap.get(r["ack_id"], {}).get("plan", ""), ack_id=r["ack_id"], fund=r["name"],
                    amount=round(a), staged_as=r["asset_type"] or "(blank)", also_in_mf=r["in_mf"], page=r["page"],
                    evidence=why, printed_line=r["printed_line"], match=r["match"]))
pre = collections.Counter()
for o in out:
    if o["decision"] == "ROUTE": pre[o["ack_id"]] += o["amount"] / 1e6
for o in out:
    g = gap.get(o["ack_id"])
    if o["decision"] == "ROUTE" and g and float(g["landed_$M"]) + pre[o["ack_id"]] > 1.1 * float(g["cert_jv_$M"]):
        o["decision"] = "HOLD"; o["evidence"] += " | plan would pass 110% of certified JV"
with open("c4_proposed.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(out[0])); w.writeheader(); w.writerows(out)

per =collections.defaultdict(lambda: [0.0, 0.0, 0, 0])
for o in out:
    k = o["ack_id"]; i = 0 if o["decision"] == "ROUTE" else 1
    per[k][i] += o["amount"] / 1e6; per[k][2 + i] += 1
with open("c4_perplan.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["plan", "ack_id", "cert_jv_$M", "landed_$M", "gap_$M", "route_$M", "route_rows", "after_$M", "after_pct_cert", "review_$M", "review_rows", "flag"])
    for k, g in sorted(gap.items(), key=lambda kv: -float(kv[1]["gap_$M"])):
        p = per[k]; cert = float(g["cert_jv_$M"]); land = float(g["landed_$M"]); after = land + p[0]
        flag = "OVER 110%" if cert and after > 1.1 * cert else ("" if p[0] else "nothing found")
        w.writerow([g["plan"], k, cert, land, g["gap_$M"], round(p[0], 1), p[2], round(after, 1), round(100 * after / cert) if cert else "", round(p[1], 1), p[3], flag])
tot = collections.Counter(); cnt = collections.Counter()
for o in out: tot[o["decision"]] += o["amount"]; cnt[o["decision"]] += 1
print({k: (cnt[k], round(v / 1e9, 2)) for k, v in tot.items()})
pp = list(csv.DictReader(open("c4_perplan.csv", encoding="utf-8")))
print("plans with route rows", sum(1 for x in pp if float(x["route_$M"]) > 0), "over110", sum(1 for x in pp if x["flag"] == "OVER 110%"))
for x in pp[:30]: print(x["plan"][:38], x["cert_jv_$M"], x["landed_$M"], x["route_$M"], x["route_rows"], x["after_pct_cert"], x["review_$M"], x["flag"])
