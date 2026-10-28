# Billing redesign — build plan (Step 1 of design doc §5)

Written 2026-10-28 after the §12 backtest spike. Engine lives in this repo as a package
`billing/`; Etere via pymssql (env `ETERE_DB_SERVER/USER/PASSWORD`, `.env` supported).
Rows are 29-column dicts keyed by letter (A–AC), as in `aggregate.py`.

## Phase A — Etere engine + backtest (acceptance gate: §11)
- [ ] `billing/calendar.py`: broadcast month, billing-month union range, `expected_billing_month` (moved from aggregate.py)
- [ ] `billing/etere.py`: connect; `contracts_active(range)`, `contract_header(id)`, `aired_spots(id, range)`, `orphan_spots(markets, range, copy_codes)`, `non_airing_lines(id, range)`, `line_owner(line_ids)`
- [ ] `billing/rates.py`: net/gross rule (§12.3), bookend halving, type rule, Decimal money, penny reconciliation (largest remainder)
- [ ] `billing/rows.py`: Etere spot → 29-col row (A bill code, B/C date, D day, E/F daypart, G length, H copy, I air time, J language, K program, M line id, N type, O estimate, P/R/T/V money, S month, U priority, W AE, X/Y/Z/AA from overlay, AB contract, AC market; Worldlink → Admin except DAL, Q keeps market)
- [ ] `billing/overlay.py`: billing-side classifications per agency/client/contract (X, Z + fee, AA, AE, notarize, EDI, do-not-mail, package), seeded from 2609 CLEANED + the agency worksheet + MAKE SURE tab
- [ ] `billing/book.py`: read MASTER / CLEANED / affidavit tabs from a book (oracle + log source)
- [ ] `billing/backtest.py` + CLI `uv run python -m billing backtest 2609`: per-contract count/gross diff, then per-line diff (date, time, rate, type, market, J, K)
- [ ] Gate: 2609 reproduces (84 contracts) with every diff explained; then 2605–2608

## Phase B — Reconciliation + exceptions
- [ ] `billing/reconcile.py`: Etere spots vs log rows matched on col M + date + air time (±90 s); classes: matched / log-only / etere-only / rate mismatch / stale contract (AB ≠ owner(M))
- [ ] Orphan recovery: unlinked `TPALINSE` rows in market + range + daypart filtered by copy code → "confirm?" list, never auto-applied
- [ ] Exceptions report (console + xlsx) — human reviews only the flagged contracts

## Phase C — Generated affidavits + CLEANED (the three Excel grids stay)
- [ ] `billing/affidavit.py`: model (header from Etere + ANAGRAF + overlay, lines, totals, network by market, shading plan §2.8, comments from `CONTRATTITESTATA.NOTE`, flags)
- [ ] Manual billing-line slot: pluggable source; Step 1 impl = MASTER rows with N in PRD/PKG/CRD/SVC/PRG + persistent rows config; WL broker-fee rows computed
- [ ] `billing/excel.py`: write affidavit tabs into a copy of the month's book (keep_vba), footer formulas, numbering in tab order skipping pre-numbered, CLEANED compile
- [ ] Gate: regenerate the 2609 book and diff affidavit tabs + CLEANED cell-by-cell against the archive

## Phase D — Live month
- [ ] Run October 2026 alongside Lee's manual close; diff; fix; adopt

## Phase E — Cuts + docs
- [ ] Remove `backfill.py`, `order_parser.py`, `orders_db.py`, `manage_db.py` (billing.db), old `validate.py` mode
- [ ] Apply §8 + §12.4 corrections to `.claude/documents/data-reference.md`

## Review
(filled in as phases complete)
