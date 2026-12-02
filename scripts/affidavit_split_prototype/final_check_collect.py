"""Read-only end check of the 2611 REG TEST book: tabs vs MASTER vs Etere."""
import collections, datetime as dt, os, re, sys, json
import openpyxl
sys.path.insert(0, "/home/scrib/dev/billing")
from aggregate import expected_billing_month
from dotenv import load_dotenv
load_dotenv("/home/scrib/dev/ctv-orderentry/.env")
import pymssql

BOOK = "/mnt/c/Work Temp/Billing/Master Billing Sheet 2611 - REG TEST.xlsm"
YM = (2026, 11)
C = {c: i for i, c in enumerate("A B C D E F G H I J K L M N O P Q R S T U V W X Y Z AA AB AC".split())}
SPECIAL = {"SCRATCH", "MASTER", "CLEANED", "FORD TALLY"}
WLRE = re.compile(r"^(DD |MA |Tatari|TAC - (DD|MA|Tatari))")
num = lambda v: float(v) if isinstance(v, (int, float)) else 0.0
def cstr(v):
    if v is None: return ""
    if isinstance(v, float) and v.is_integer(): v = int(v)
    return str(v).strip()

wbv = openpyxl.load_workbook(BOOK, read_only=True, data_only=True)
wbf = openpyxl.load_workbook(BOOK, read_only=True, data_only=False)

# ---------- MASTER ----------
MG = collections.OrderedDict(); mskip = collections.Counter()
def gkey(r):
    ab = cstr(r[C["AB"]]); prod = cstr(r[C["N"]]) in ("PRD", "SVC")
    if ab.isdigit() and ab != "0": return ("C", ab, prod)
    return ("B", cstr(r[C["A"]]), prod)
for r in wbv["MASTER"].iter_rows(min_row=2, max_col=29, values_only=True):
    if not any(v is not None for v in r): continue
    if cstr(r[C["AA"]]).upper() == "N": mskip["AA=N"] += 1; continue
    s = r[C["S"]]
    if not (isinstance(s, dt.datetime) and (s.year, s.month) == YM): mskip["month " + str(s)[:7]] += 1; continue
    if "DO NOT INVOICE" in cstr(r[C["A"]]).upper(): mskip["DNI"] += 1; continue
    g = MG.setdefault(gkey(r), {"A": cstr(r[C["A"]]), "n": 0, "P": 0.0, "mk": set()})
    g["n"] += 1; g["P"] += num(r[C["P"]]); g["mk"].add(cstr(r[C["AC"]]))

# ---------- tabs ----------
tabs = []; TG = collections.defaultdict(lambda: {"n": 0, "P": 0.0, "tabs": set()})
linekeys = collections.defaultdict(set)
for ws in wbv.worksheets:
    t = ws.title
    if t in SPECIAL or t.startswith("SAMPLE") or t.startswith("MAKE SURE"): continue
    rows = list(ws.iter_rows(min_row=1, max_row=9000, max_col=29, values_only=True))
    lbl = next((k for k, r in enumerate(rows[:40]) if r[0] == "Bill Code"), None)
    if lbl is None: tabs.append({"tab": t, "nolayout": True}); continue
    frows = list(wbf[t].iter_rows(min_row=1, max_row=len(rows), max_col=29, values_only=True))
    foot = next((k for k in range(lbl + 1, len(rows)) if rows[k][8] == "Subtotals" or rows[k][3] == "COPY LIST"), None)
    if foot is None: tabs.append({"tab": t, "nolayout": True}); continue
    L = rows[lbl + 1:foot]
    info = {"tab": t, "wl": bool(WLRE.match(t)), "nkb": t.startswith("NKB"), "n": len(L), "lbl": lbl + 1, "foot": foot + 1,
            "P": sum(num(r[C["P"]]) for r in L), "T": sum(num(r[C["T"]]) for r in L),
            "ab": collections.Counter(cstr(r[C["AB"]]) for r in L), "mk": collections.Counter(cstr(r[C["AC"]]) for r in L),
            "A": collections.Counter(cstr(r[C["A"]]) for r in L), "types": collections.Counter(cstr(r[C["N"]]) for r in L),
            "months": collections.Counter((r[C["S"]].strftime("%Y-%m") if isinstance(r[C["S"]], dt.datetime) else cstr(r[C["S"]])) for r in L),
            "aaN": sum(1 for r in L if cstr(r[C["AA"]]).upper() == "N"),
            "blankI": sum(1 for r in L if cstr(r[C["N"]]) in ("COM", "BB", "BNS", "AV") and r[C["I"]] in (None, "")),
            "blankrows": sum(1 for r in L if not cstr(r[C["A"]])),
            "est": collections.Counter(cstr(r[C["O"]]) for r in L)}
    # header: find by labels
    hdr = {}
    for k in range(0, lbl):
        r = rows[k]
        for j, v in enumerate(r):
            if isinstance(v, str) and v.strip() in ("Client", "Contact", "Address", "Phone", "Email", "Advertiser", "Estimate", "Billing Type", "Billing Cycle", "Market", "Billing Date", "Contract Number"):
                val = next((r[m] for m in range(j + 1, min(j + 4, 29)) if r[m] is not None), None)
                hdr.setdefault(v.strip(), val)
    info["hdr"] = hdr; info["title"] = next((v for v in rows[0] if isinstance(v, str) and "AFFIDAVIT OF" in v), None)
    info["affno"] = [v for v in rows[0][:8] if v is not None]
    # footer
    fr = rows[foot]; ff = frows[foot]
    info["footP"] = fr[C["P"]]; info["footPf"] = ff[C["P"]]; info["footLf"] = ff[C["L"]]
    com = None; net = None; comlab = None
    for k in range(foot + 1, min(foot + 5, len(rows))):
        r = rows[k]
        if r[8] == "Net Amount Due": net = r[C["P"]]; info["netf"] = frows[k][C["P"]]; break
        if r[C["O"]] is not None or r[C["P"]] is not None or r[8]: com = r[C["P"]]; comlab = r[8]; info["comrate"] = r[C["O"]]
    info["com"] = com; info["comlab"] = comlab; info["net"] = net
    cm = None; hascm = False
    for k in range(foot, min(foot + 40, len(rows))):
        if rows[k][1] == "COMMENTS": hascm = True; cm = rows[k + 1][1] if k + 1 < len(rows) else None; break
    info["comments"] = cm; info["hascm"] = hascm
    pay = [cstr(rows[k][j]) for k in range(foot, min(foot + 14, len(rows))) for j in (8, 9) if rows[k][j] is not None]
    info["pay"] = pay
    tabs.append(info)
    if not info["wl"] and not info["nkb"]:
        for r in L:
            k = gkey(r); TG[k]["n"] += 1; TG[k]["P"] += num(r[C["P"]]); TG[k]["tabs"].add(t)
            linekeys[(cstr(r[C["A"]]), str(r[C["B"]]), cstr(r[C["H"]]), str(r[C["I"]]), cstr(r[C["N"]]), cstr(r[C["AB"]]), cstr(r[C["AC"]]), round(num(r[C["P"]]), 2))].add(t)

# ---------- Etere ----------
conn = pymssql.connect(server=os.getenv("ETERE_DB_SERVER"), user=os.getenv("ETERE_DB_USER"), password=os.getenv("ETERE_DB_PASSWORD"), database="Etere_crossing", login_timeout=15)
cur = conn.cursor(as_dict=True)
cur.execute("""SELECT cr.ID_CONTRATTITESTATA AS cid, cr.IMPORTO, cr.CONTROLLACAPOFILA AS is_top, cr.CONTROLLAFINEFILA AS is_bottom, CAST(tp.DATA AS DATE) AS air_date
    FROM TPALINSE tp JOIN trafficPalinse tpa ON tpa.id_tpalinse = tp.ID_TPALINSE JOIN CONTRATTIRIGHE cr ON cr.ID_CONTRATTIRIGHE = tpa.id_contrattirighe
    WHERE CAST(tp.DATA AS DATE) >= %s AND CAST(tp.DATA AS DATE) <= %s""", ("2026-10-26", "2026-11-30"))
E = collections.defaultdict(list)
for s in cur.fetchall():
    d = s["air_date"] if isinstance(s["air_date"], dt.date) else dt.date.fromisoformat(str(s["air_date"]))
    rate = float(s["IMPORTO"] or 0)
    if s["is_top"] and s["is_bottom"]: rate /= 2
    E[str(s["cid"])].append((d, rate))
ids = sorted({int(c) for c in E} | {int(a) for i in tabs if not i.get("nolayout") for a in i["ab"] if a.isdigit() and a != "0"})
H = {}
for i in range(0, len(ids), 500):
    chunk = ids[i:i + 500]
    cur.execute("SELECT ID_CONTRATTITESTATA AS cid, COD_CONTRATTO, CUSTOMERREF, DESCRIZIONE, NOTE FROM CONTRATTITESTATA WHERE ID_CONTRATTITESTATA IN (%s)" % ",".join(str(x) for x in chunk))
    for r in cur.fetchall(): H[str(r["cid"])] = r
conn.close()

out = {"mskip": dict(mskip), "tabs": tabs, "MG": {"|".join(map(str, k)): {**v, "mk": sorted(v["mk"])} for k, v in MG.items()},
       "TG": {"|".join(map(str, k)): {"n": v["n"], "P": v["P"], "tabs": sorted(v["tabs"])} for k, v in TG.items()},
       "dups": [(list(k), sorted(v)) for k, v in linekeys.items() if len(v) > 1],
       "E": {c: v for c, v in E.items()}, "H": H}
json.dump(out, open(os.path.join(os.path.dirname(__file__), "final_check.json"), "w"), default=str)
print("tabs", len(tabs), "master groups", len(MG), "tab groups", len(TG), "etere contracts", len(E))
