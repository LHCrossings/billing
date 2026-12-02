"""Dry-run planner: MASTER November lines -> tabs. Writes reg_plan.json. Read-only."""
import openpyxl, collections, json, sys, datetime as dt, re
BOOK=sys.argv[1]; OUT=sys.argv[2]
L="A B C D E F G H I J K L M N O P Q R S T U V W X Y Z AA AB AC".split()
PINK={"CA Black Media","ACM Airtime","ACM PROD"}
wb=openpyxl.load_workbook(BOOK,read_only=True,data_only=True)
names=wb.sheetnames
def secs(v):
    if isinstance(v,dt.timedelta): return v.total_seconds()
    if isinstance(v,dt.time): return v.hour*3600+v.minute*60+v.second
    if isinstance(v,dt.datetime): return v.hour*3600+v.minute*60+v.second
    if isinstance(v,(int,float)): return float(v)*86400
    if isinstance(v,str):
        m=re.match(r"\s*(\d+):(\d+)(?::(\d+))?",v)
        if m: return int(m[1])*3600+int(m[2])*60+int(m[3] or 0)
    return 1e9
# ---- tabs (regular + pink)
i0=names.index("CLEANED")+1
wl=lambda n:n.split()[0] in ("DD","MA","Tatari","TAC")
i1=min(i for i,n in enumerate(names) if wl(n))
tabs=collections.OrderedDict()
for n in names[i0:i1]:
    if n=="FORD TALLY": continue
    ws=wb[n]; t={"tab":n,"label":None,"footer":None,"AB":collections.Counter(),"A":collections.Counter(),"O":collections.Counter(),"N":collections.Counter(),"agency":False}
    for r,row in enumerate(ws.iter_rows(min_row=1,max_col=29,values_only=True),1):
        row=tuple(row)+(None,)*(29-len(row))
        if t["label"] is None:
            if row[0]=="Bill Code": t["label"]=r
            continue
        if t["footer"] is None:
            if row[3]=="COPY LIST" or row[8]=="Subtotals": t["footer"]=r; continue
            if row[0] is not None:
                t["AB"][str(row[27]).strip()]+=1; t["A"][str(row[0]).strip()]+=1; t["O"][str(row[14]).strip()]+=1; t["N"][str(row[13])]+=1
        else:
            if row[8]=="Agency Commission": t["agency"]=True
            if r>t["footer"]+4: break
    t["kind"]="PROD" if t["N"] and all(k in ("PRD","SVC") for k in t["N"]) else "AIR"
    t["contract"]=next((k for k,_ in t["AB"].most_common() if k.isdigit() and k!="0"),"")
    t["billA"]=t["A"].most_common(1)[0][0] if t["A"] else ""
    t["est"]=t["O"].most_common(1)[0][0] if t["O"] else ""
    tabs[n]=t
# ---- MASTER
drop=collections.Counter(); groups=collections.OrderedDict(); rows={}
for i,r in enumerate(wb["MASTER"].iter_rows(min_row=2,max_col=29,values_only=True),2):
    if not any(v is not None for v in r): continue
    x=dict(zip(L,r)); s=x["S"]
    if str(x["AA"]).strip().upper()=="N": drop["no affidavit (AA=N)"]+=1; continue
    if not isinstance(s,dt.datetime): drop["month not a date"]+=1; continue
    if (s.year,s.month)!=(2026,11): drop[f"month {s:%Y-%m}"]+=1; continue
    if "DO NOT INVOICE" in str(x["A"]).upper(): drop["DNI"]+=1; continue
    ab=str(x["AB"]).strip() if x["AB"] is not None else ""
    ab=ab if ab.isdigit() and ab!="0" else ""
    kind="PROD" if str(x["N"]) in ("PRD","SVC") else "AIR"
    A=str(x["A"]).strip()
    key=(ab or A,kind)
    g=groups.setdefault(key,{"contract":ab,"kind":kind,"A":A,"O":collections.Counter(),"n":0,"gross":0.0,"types":collections.Counter(),"mk":[],"Z":str(x["Z"]),"Yv":[str(x["Y"])],"rows":[]})
    g["n"]+=1; g["gross"]+=float(x["P"] or 0); g["types"][str(x["N"])]+=1; g["O"][str(x["O"]).strip() if x["O"] is not None else ""]+=1
    g["rows"].append((A,ab,str(x["AC"]),x["B"] or dt.datetime(1900,1,1),secs(x["I"]),i,str(x["N"])))
print("dropped:",dict(drop))
# ---- match
MK={"CMP","CVC","DAL","HOU","LAX","MMT","NYC","SEA","SFO","WDC"}
def base(A): return re.sub(r"\s+PROD(UCTION)?$","",A,flags=re.I).strip().lower()
def agency(A): return base(A).split(":")[0].strip()
for t in tabs.values(): t["mk"]=None
for n in tabs:
    ws=wb[n]; t=tabs[n]; m=collections.Counter()
    if t["label"] and t["footer"]:
        for row in ws.iter_rows(min_row=t["label"]+1,max_row=t["footer"]-1,min_col=29,max_col=29,values_only=True): m[str(row[0])]+=1
    t["mks"]=sorted(m)
used={}
def free(n): return n not in used and n not in PINK
def take(g,n,how): used[n]=g; g["tab"]=n; g["how"]=how
pink_groups=[]
for key,g in groups.items():
    g["mks"]=sorted({r[2] for r in g["rows"]}); g["est"]=g["O"].most_common(1)[0][0]; g["est"]="" if g["est"]=="None" else g["est"]
    if any(tabs[p]["contract"]==g["contract"] and g["contract"] for p in PINK): g["how"]="PINK"; pink_groups.append(g)
todo=[g for g in groups.values() if g.get("how")!="PINK"]
for g in todo:   # 1 same contract + same agency + kind
    if g["contract"]:
        c=[n for n,t in tabs.items() if free(n) and t["contract"]==g["contract"] and t["kind"]==g["kind"] and agency(t["billA"])==agency(g["A"])]
        if c: take(g,c[0],"same contract")
def one2one(label,tabkey,grpkey):
    for g in todo:
        if "tab" in g: continue
        c=[n for n,t in tabs.items() if free(n) and t["kind"]==g["kind"] and tabkey(t)==grpkey(g)]
        o=[h for h in todo if "tab" not in h and h["kind"]==g["kind"] and grpkey(h)==grpkey(g)]
        if len(c)==1 and len(o)==1: take(g,c[0],label)
one2one("same client + estimate",lambda t:(base(t["billA"]),t["est"]),lambda g:(base(g["A"]),g["est"] or "~"))
one2one("same client + market",lambda t:(base(t["billA"]),tuple(t["mks"])),lambda g:(base(g["A"]),tuple(g["mks"])))
one2one("same client",lambda t:base(t["billA"]),lambda g:base(g["A"]))
# ---- names
def clean(s): return re.sub(r"[\\/*?:\[\]]","",s)
def word(A):
    w=[x for x in re.split(r"[ ,:]+",A) if x and x.lower() not in ("the","a")]
    return w[0] if w else "New"
def rename(nm,t,g):
    """swap the old estimate / market tokens in a tab name for the new ones; None if nothing to anchor on"""
    out=re.sub(r"\s*\(\d+\)$","",nm); hit=False
    oe,ne=t["est"],g["est"]
    if oe and oe!="None" and ne and oe in out:
        out=out.replace(oe,ne); hit=True
    elif oe and ne and "-" in oe and oe.split("-")[0] in out: out=out.replace(oe.split("-")[0],ne.split("-")[0]); hit=True
    if len(t["mks"])==1 and len(g["mks"])==1 and t["mks"][0]!=g["mks"][0]:
        if re.search(rf"\b{t['mks'][0]}\b",out): out=re.sub(rf"\b{t['mks'][0]}\b",g["mks"][0],out); hit=True
        elif not hit: return None
    return out if hit or (oe in ("","None") and not ne) else None
def pick(pred): return next(n for n,t in tabs.items() if n not in PINK and t["label"]==12 and pred(t))
BLANK={"AIRag":pick(lambda t:t["kind"]=="AIR" and t["agency"]),"AIRna":pick(lambda t:t["kind"]=="AIR" and not t["agency"]),"PROD":pick(lambda t:t["kind"]=="PROD" and not t["agency"])}
for g in todo:
    g["final"]=None
    if "tab" in g:
        t=tabs[g["tab"]]
        if g["how"]!="same contract" or (t["est"] not in ("","None") and g["est"] and t["est"]!=g["est"] and t["est"] in g["tab"]):
            r=rename(g["tab"],t,g)
            if r and r!=g["tab"]: g["final"]=r
        continue
    g["new"]=True
    same=[n for n,t in tabs.items() if n not in PINK and t["kind"]==g["kind"] and base(t["billA"])==base(g["A"])]
    ag=[n for n,t in tabs.items() if n not in PINK and t["kind"]==g["kind"] and agency(t["billA"])==agency(g["A"]) and ":" in g["A"]]
    air=next((h for h in todo if h["kind"]=="AIR" and h["contract"] and h["contract"]==g["contract"]),None) if g["kind"]=="PROD" else None
    nm=None
    if same:
        cands=[(rename(n,tabs[n],g),n) for n in same]; good=[c for c in cands if c[0]]
        g["copy_from"]=(good[0][1] if good else same[-1]); nm=good[0][0] if good else None
        g["how"]=f"NEW, copy of '{g['copy_from']}'"; g["hdr"]="keep"
    elif ag:
        g["copy_from"]=ag[-1]; g["how"]=f"NEW, header of '{ag[-1]}' (same agency)"; g["hdr"]="advertiser"
    else:
        key="PROD" if g["kind"]=="PROD" else ("AIRag" if g["Z"].lower().startswith("agency") else "AIRna")
        g["copy_from"]=BLANK[key]; g["how"]="NEW, blank header"; g["hdr"]="blank"
    if not nm: nm=f"{word(g['A'])} {g['contract'] or g['est'] or ''}".strip()
    g["air"]=air
    g["final"]=nm
for g in todo:   # PROD names follow the airtime tab
    if g.get("new") and g["kind"]=="PROD":
        a=g.get("air")
        if a: g["final"]=(a["final"] or a["tab"])+" PROD"
        elif not g["final"].upper().endswith("PROD"): g["final"]+=" PROD"
    if g["final"] and "DAL" in g["mks"] and not g["final"].startswith("TAC"): g["final"]="TAC - "+g["final"]
delete=[n for n in tabs if n not in used and n not in PINK]
keepnames=(set(names)-set(delete))-{g["tab"] for g in todo if g.get("tab") and g["final"]}
for g in todo:
    if g["final"]:
        n=clean(g["final"])[:31].strip(); b_=n; k_=2
        while n.lower() in {x.lower() for x in keepnames}:
            suf=f" ({k_})"; n=b_[:31-len(suf)]+suf; k_+=1
        keepnames.add(n); g["final"]=n
# ---- order + output
plan=[]; k=0; rank={}
for g in sorted(todo,key=lambda g:(base(g["A"]),g["contract"],g["kind"])):
    rs=sorted(g["rows"],key=lambda r:(r[2],r[3],r[4],r[5]))
    mk=[]
    for r in rs:
        if r[2] not in mk: mk.append(r[2])
    first=k+2
    for r in rs: k+=1; rank[r[5]]=k
    A=re.sub(r"\s+PROD(UCTION)?$","",g["A"],flags=re.I)
    plan.append({"tab":g.get("tab"),"final":g["final"],"new":bool(g.get("new")),"copy_from":g.get("copy_from"),"hdr":g.get("hdr","keep"),"how":g["how"],"contract":g["contract"],"kind":g["kind"],"A":g["A"],
                 "client":A.split(":")[0].strip(),"advertiser":A.split(":")[-1].strip(),"est":g["est"],"billtype":g["rows"] and str(next(iter(g.get("Yv",["Broadcast"])))),
                 "n":g["n"],"gross":round(g["gross"],2),"first":first,"last":k+1,"markets":mk,"mkrun":[sum(1 for r in rs if r[2]==m) for m in mk],"types":dict(g["types"]),
                 "pkg_first":rs[0][6]=="PKG" and g["n"]>1,"dal":"DAL" in mk,"old_contract":tabs[g["tab"]]["contract"] if g.get("tab") else ""})
maxrow=max(max(r[5] for r in g["rows"]) for g in groups.values())
json.dump({"plan":plan,"delete":delete,"rank":rank,"total":k},open(OUT,"w"))
print(f"\nlines to place: {k} in {len(plan)} tabs | pink (left as is): {[(g['contract'],g['kind'],g['n']) for g in pink_groups]}")
print("blank templates:",BLANK)
for p in plan:
    nm=p["final"] or p["tab"]
    print(f"{p['how'][:44]:44} | {nm:31} | {p['contract'] or '-':>5} {p['kind']:4} n={p['n']:4} ${p['gross']:>9,.2f} est={p['est'][:10]:10} mk={','.join(p['markets'])[:11]:11} {p['A'][:38]}" + (f"  [renamed from '{p['tab']}']" if p['tab'] and p['final'] else "") + (f"  [tab had {p['old_contract']}]" if p['old_contract'] and p['old_contract']!=p['contract'] else ""))
print("\nDELETE (no November lines):"); [print("  ",n, tabs[n]["contract"], tabs[n]["billA"][:50]) for n in delete]
