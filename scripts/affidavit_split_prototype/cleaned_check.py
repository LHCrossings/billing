"""Read-only: CLEANED vs affidavit tabs after numbering and compile (2611 book)."""
import collections, datetime as dt, re, sys
import openpyxl
P = sys.argv[1] if len(sys.argv) > 1 else '/mnt/c/Work Temp/Billing/Master Billing Sheet 2611.xlsm'
wb = openpyxl.load_workbook(P, read_only=True, data_only=True)
SPECIAL = {'SCRATCH', 'MASTER', 'CLEANED', 'FORD TALLY'}
def cs(v):
    if v is None: return ''
    if isinstance(v, float) and v.is_integer(): v = int(v)
    return str(v).strip()
num = lambda v: float(v) if isinstance(v, (int, float)) else 0.0
def key(r): return (cs(r[0]), str(r[1])[:10], cs(r[7]), str(r[8]), cs(r[13]), round(num(r[15]), 2), cs(r[27]), cs(r[28]))
tabs = []; TL = collections.Counter(); TLsrc = collections.defaultdict(set); G = collections.defaultdict(lambda: [0, 0.0, 0.0, set()])
for ws in wb.worksheets:
    t = ws.title
    if t in SPECIAL or t.startswith('SAMPLE') or t.startswith('MAKE SURE'): continue
    on = False; n = 0; g = 0.0; info = {'tab': t, 'hdr': {}}
    for k, r in enumerate(ws.iter_rows(min_row=1, max_col=29, values_only=True)):
        if not on:
            if k == 0: info['a1'] = r[0]; info['no'] = r[3]; info['row1'] = [v for v in r[:8] if v is not None]
            for j, v in enumerate(r):
                if isinstance(v, str) and v.strip() in ('Email', 'Invoices', 'Client', 'Contract Number'):
                    val = next((r[m] for m in range(j + 1, min(j + 4, 29)) if r[m] is not None), None)
                    info['hdr'].setdefault(v.strip(), []).append(val)
            if r[0] == 'Bill Code': on = True
            if k > 45: break
            continue
        if r[8] == 'Subtotals' or r[3] == 'COPY LIST': info['footP'] = r[15]; break
        n += 1; g += num(r[15]); info.setdefault('lines', []).append(r)
    info['n'] = n; info['P'] = g; tabs.append(info)
names = [t['tab'] for t in tabs]
template = lambda t: t in ('NKB - 4 WEEK', 'NKB - 5 WEEK')
print('== 1. affidavit numbers')
nos = collections.defaultdict(list)
for t in tabs:
    if template(t['tab']): continue
    nos[cs(t.get('no'))].append(t['tab'])
bad = {k: v for k, v in nos.items() if len(v) > 1 or not re.fullmatch(r'26\d\d-\d{3}', k)}
print('  tabs', sum(len(v) for v in nos.values()), '| not unique or bad format:', bad or 'none')
seq = sorted(int(k[5:]) for k in nos if k.startswith('2611-'))
low = [s for s in seq if s < 500]; hi = [s for s in seq if s >= 500]
print('  2611 regular range', low[0], '-', low[-1], 'count', len(low), 'gaps', sorted(set(range(low[0], low[-1] + 1)) - set(low)) or 'none', '| 500+ :', {k: v for k, v in nos.items() if k[5:].isdigit() and int(k[5:]) >= 500})
order = [(t['tab'], cs(t.get('no'))) for t in tabs if not template(t['tab'])]
dis = [(a, b) for (a, na), (b, nb) in zip(order, order[1:]) if na.startswith('2611-') and nb.startswith('2611-') and int(na[5:]) < 500 and int(nb[5:]) < 500 and int(nb[5:]) != int(na[5:]) + 1]
print('  numbers not in tab order at:', dis or 'none')
print('== 2. CLEANED vs tabs')
CL = collections.Counter(); top = []; cn = 0; cg = 0.0; CG = collections.defaultdict(lambda: [0, 0.0])
for k, r in enumerate(wb['CLEANED'].iter_rows(min_row=2, max_col=29, values_only=True)):
    if not any(v is not None for v in r): continue
    if k < 5: top.append(r); continue
    CL[key(r)] += 1; cn += 1; cg += num(r[15]); CG[(cs(r[0]), cs(r[27]))][0] += 1; CG[(cs(r[0]), cs(r[27]))][1] += num(r[15])
for r in top: print('  top:', cs(r[0])[:40], '|', cs(r[7]), '| gross', r[15], '| net', r[21])
tn = 0; tg = 0.0; TGp = collections.defaultdict(lambda: [0, 0.0, set()])
for t in tabs:
    if template(t['tab']) or 'MAIL THIS' in t['tab']: continue
    for r in t.get('lines', []):
        TL[key(r)] += 1; TLsrc[key(r)].add(t['tab']); tn += 1; tg += num(r[15])
        x = TGp[(cs(r[0]), cs(r[27]))]; x[0] += 1; x[1] += num(r[15]); x[2].add(t['tab'])
print(f'  tab lines (without MAIL THIS and templates): {tn}  gross {tg:,.2f}')
print(f'  CLEANED lines (row 7 down):                  {cn}  gross {cg:,.2f}')
for g in sorted(set(TGp) | set(CG)):
    a = TGp.get(g, [0, 0.0, set()]); b = CG.get(g, [0, 0.0])
    if a[0] != b[0] or abs(a[1] - b[1]) > 0.005: print('  DIFF', g, 'tabs', a[0], round(a[1], 2), sorted(a[2]), '| CLEANED', b[0], round(b[1], 2))
miss = TL - CL; extra = CL - TL
print('  line-level: in tabs, not in CLEANED:', sum(miss.values()), '| in CLEANED, not in tabs:', sum(extra.values()))
for kx, v in list(miss.items())[:8]: print('    tab only ', v, kx, sorted(TLsrc[kx]))
for kx, v in list(extra.items())[:8]: print('    CLEANED only', v, kx)
print('== 3. cell A1 email vs header')
for t in tabs:
    if template(t['tab']): continue
    a1 = cs(t.get('a1')); em = [cs(e).lower() for f in ('Email', 'Invoices') for e in t['hdr'].get(f, []) if e]
    if a1 and '@' in a1:
        dom = a1.lower().split('@')[1]
        if a1.lower() not in em and not any(dom in e for e in em): print('  ', t['tab'], '| A1', a1, '| header emails', em)
    elif a1: print('  ', t['tab'], '| A1', a1)
