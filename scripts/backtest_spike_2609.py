"""Backtest spike (2026-10-28): can an Etere query by contract reproduce the 2609 CLEANED tab?

Read-only. Results and rules derived from it are in BILLING_REDESIGN_DESIGN.md §12.

Run from ctv-orderentry's venv (has pymssql + python-dotenv), e.g.:
    /home/scrib/dev/ctv-orderentry/.venv/bin/python -I scripts/backtest_spike_2609.py
Env: ETERE_DB_SERVER / ETERE_DB_USER / ETERE_DB_PASSWORD (loaded from ctv-orderentry/.env),
     BILLING_BOOK (default: the 2609 archive under C:\\Work Temp\\Billing\\Miscellany).
"""
import collections
import datetime as dt
import os
import sys
from pathlib import Path

import openpyxl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from aggregate import expected_billing_month  # noqa: E402

try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parents[2] / "ctv-orderentry" / ".env")
except ImportError:
    pass
import pymssql  # noqa: E402

BOOK = os.getenv("BILLING_BOOK", "/mnt/c/Work Temp/Billing/Miscellany/Master Billing Sheet 2609.xlsm")
YEAR, MONTH = 2026, 9
DATE_FROM, DATE_TO = "2026-08-31", "2026-09-30"  # union of broadcast + calendar September
COLS = "A B C D E F G H I J K L M N O P Q R S T U V W X Y Z AA AB AC".split()
MKT = {1: "NYC", 2: "CMP", 3: "HOU", 4: "SFO", 5: "SEA", 6: "LAX", 7: "CVC", 8: "WDC", 9: "MMT", 10: "DAL"}


def load_oracle(book: str) -> dict:
    """CLEANED grouped by col AB: {contract: {n, gross, Y, bill_code, types}}."""
    wb = openpyxl.load_workbook(book, read_only=True, data_only=True)
    ws = wb["CLEANED"]
    groups: dict = collections.OrderedDict()
    for r in ws.iter_rows(min_row=2, max_col=29, values_only=True):
        if not any(v is not None for v in r):
            continue
        rec = dict(zip(COLS, r))
        ab = str(rec["AB"]).strip() if rec["AB"] is not None else ""
        if ab in ("", "0", "N", "None"):
            continue
        g = groups.setdefault(ab, {"bill_code": rec["A"], "n": 0, "gross": 0.0, "Y": rec["Y"], "types": collections.Counter()})
        g["n"] += 1
        g["gross"] += float(rec["P"] or 0)
        g["types"][str(rec["N"])] += 1
    wb.close()
    return groups


def placed_row_rate(line_rate, is_top, is_bottom) -> float:
    rate = float(line_rate or 0)
    return rate / 2 if (is_top and is_bottom) else rate


def main() -> None:
    oracle = load_oracle(BOOK)
    conn = pymssql.connect(server=os.getenv("ETERE_DB_SERVER", "100.85.38.72"), user=os.getenv("ETERE_DB_USER"),
                           password=os.getenv("ETERE_DB_PASSWORD"), database="Etere_crossing", login_timeout=10)
    cur = conn.cursor(as_dict=True)
    results = []
    for cid, o in oracle.items():
        cur.execute(
            """
            SELECT cr.IMPORTO, cr.CONTROLLACAPOFILA AS is_top, cr.CONTROLLAFINEFILA AS is_bottom,
                   cr.COD_USER AS market_id, CAST(tp.DATA AS DATE) AS air_date, tp.NEWTYPE
            FROM TPALINSE tp
            JOIN trafficPalinse tpa ON tpa.id_tpalinse = tp.ID_TPALINSE
            JOIN CONTRATTIRIGHE cr ON cr.ID_CONTRATTIRIGHE = tpa.id_contrattirighe
            WHERE cr.ID_CONTRATTITESTATA = %s
              AND CAST(tp.DATA AS DATE) >= %s AND CAST(tp.DATA AS DATE) <= %s
            """,
            (int(cid), DATE_FROM, DATE_TO),
        )
        n, gross, types = 0, 0.0, collections.Counter()
        for s in cur.fetchall():
            d = s["air_date"] if isinstance(s["air_date"], dt.date) else dt.date.fromisoformat(str(s["air_date"]))
            if expected_billing_month(d, o["Y"] or "Broadcast") != (YEAR, MONTH):
                continue
            rate = placed_row_rate(s["IMPORTO"], s["is_top"], s["is_bottom"])
            n += 1
            gross += rate
            types["BNS" if rate == 0 else (s["NEWTYPE"] or "COM")] += 1
        results.append((cid, o, n, round(gross, 2), dict(types)))
    conn.close()

    exact = sum(1 for _, o, n, g, _ in results if o["n"] == n and abs(o["gross"] - g) < 0.005)
    print(f"contracts: {len(results)} | count+gross exact: {exact} | count exact: {sum(1 for _, o, n, _, _ in results if o['n'] == n)}")
    for cid, o, n, g, types in results:
        dn, dg = n - o["n"], g - o["gross"]
        flag = "" if (dn == 0 and abs(dg) < 0.005) else f"dn={dn:+d} dg={dg:+.2f} oracle={dict(o['types'])} etere={types}"
        print(f"{cid:>5} {str(o['bill_code'])[:32]:32} {str(o['Y']):9} | {o['n']:5} {n:5} | {o['gross']:10,.2f} {g:10,.2f} | {flag}")


if __name__ == "__main__":
    main()
