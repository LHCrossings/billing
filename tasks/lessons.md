# Lessons Learned

Rules derived from corrections during development. Review at session start.

<!-- Format:
## [short rule title]
**Rule:** what to do or avoid
**Why:** reason / past incident
**How to apply:** when this kicks in
-->

## Update lessons files after corrections
**Rule:** After any correction or new guidance from the user, add an entry to both `tasks/lessons.md` and `memory/feedback_lessons.md`.
**Why:** User explicitly asked for this so rules accumulate and mistakes don't repeat.
**How to apply:** Any time the user corrects an approach, clarifies a preference, or says "remember to..." — log it immediately in both files.

## Pull and read BILLING_REDESIGN_DESIGN.md before proposing plans
**Rule:** `git pull` and read `BILLING_REDESIGN_DESIGN.md` before proposing any billing plan or architecture. Never build on `billing.db` — it is being retired (with `backfill.py`/`order_parser.py`); Lee considers it entirely unnecessary and Etere is the source of truth.
**Why:** Lee works across two machines (WSL + Windows); either clone and its per-machine Claude memory can be stale. A 2026-07-07 WSL session proposed a billing.db-based completion plan that the Windows walkthrough had already obsoleted, and it had to be withdrawn after pushing.
**How to apply:** At session start on either machine: pull, read the design doc's §1 (north star) and §9 (resume point), and treat committed docs as authoritative over per-machine memory.

## Splitting SCRATCH into affidavit tabs: lines first, then L5 and L10
**Rule:** When you distribute SCRATCH lines into affidavit tabs, always do the steps in this order: (1) put the sorted lines for the contract into the tab, (2) set L5 to the estimate of those lines (`=O13`), (3) set L10 to the contract number of those lines (`=AB13`).
**Why:** Lee stated this on 2026-12-02 after the first Worldlink split test on the 2611 book. The header must come from the lines in the tab, not from last month's values. (Lee said "the correct affidavit" for L10; L10 is the Contract Number cell, so this is read as the contract number.)
**How to apply:** Each time the split runs, for each tab. Worldlink rules from the same session: tabs for the Dallas market start with `TAC` and use The Asian Channel template; a contract with no tab gets a new tab; a tab with no lines this month is deleted. Work on a copy of the book with Excel automation, not on the original.


## Worldlink affidavit comments come from the Etere contract note
**Rule:** After the split, fill the comments box (the merged cell in col B below the `COMMENTS` label) from `CONTRATTITESTATA.NOTE` for the contract in the tab. DD and TAC tabs: copy the note exactly; on TAC tabs add a blank line and `THE ASIAN CHANNEL` after it. MA and Tatari tabs: do not change the comments box.
**Why:** Lee approved this on 2026-12-02 (2611 book). The MA and Tatari notes in Etere are traffic instructions (spot separation), not text for the client. Lee also confirmed that L10 holds the contract number.
**How to apply:** Each month, as the last step of the Worldlink split. Show Lee the old and new text for each tab.


## Worldlink split: last steps are broker fees in CLEANED and an empty SCRATCH
**Rule:** After the Worldlink lines are in their tabs: (1) write the two broker fees into the CLEANED tab, col P of the rows `Worldlink Crossings Broker Fees` (national tabs) and `Worldlink TAC Broker Fees` (TAC tabs), and replace any value that is there; cols R and V are formulas (`=P`) and stay. Fee = `-round(gross x 0.85 x 0.10, 2)`. (2) Delete the placed lines from SCRATCH.
**Why:** Lee asked for both on 2026-12-02 (2611 book). The fees must agree with the totals in the Worldlink export message.
**How to apply:** Calculate the gross from the footers of the tabs, not from SCRATCH. Delete SCRATCH lines only when the line count in the tabs is equal to the line count in SCRATCH.


## Regular affidavit split: rules from the first test (2611 book)
**Rule:** (1) A MASTER line is eligible when col AA is not N and the month in col S is the billing month; the day in col S does not matter. Discard other months. (2) Remove last month's lines from a tab before you add the new lines. (3) Match lines to tabs by contract number first (the client must also agree, because old lines can carry a wrong number), then by client + estimate, then by client + market. (4) No tab: make one, copied from a tab of the same client or agency; name it like its sibling tabs, or `<Agency word> <contract>`. (5) A tab with no lines this month is deleted. (6) PRD and SVC lines go on their own `PROD` tab. (7) A DAL market tab is a The Asian Channel affidavit and its name starts with `TAC`. (8) Tabs with a pink tab colour were demand billed; do not change them and do not place their lines again. (9) A PKG billing line goes to the top of its tab in light blue; a multi-market tab alternates light blue by market.
**Why:** Lee gave these rules on 2026-12-02. The aim is a first pass that saves the hours of manual separation; Lee then corrects headers one tab at a time. Etere is to become the source of the header data.
**How to apply:** Each month. Prototype scripts are in `scripts/affidavit_split_prototype/` (they have the 2611 paths in them). In Excel automation the light blue is `ThemeColor = 4` with tint 0.8; `ThemeColor = 3` is a different colour.


## Affidavit row heights: regular 45, Worldlink 15
**Rule:** After the split, set the spot rows of each regular affidavit tab to row height 45. Worldlink tabs stay at 15.
**Why:** Lee stated this on 2026-12-02. Lee does a final pass on each workbook and makes rows smaller by hand where necessary, but all regular affidavits must start at 45.
**How to apply:** Each month, as part of the regular split (spot rows only: the rows between the label row and the Subtotals row). Do not change the pink demand-billed tabs.


## NKB affidavit comes from the 4-week or 5-week template, not from MASTER
**Rule:** Each month the book needs one NKB (Shop LC overnight programming) affidavit. Count the weeks in the broadcast month. Copy the template tab `NKB - 4 WEEK` or `NKB - 5 WEEK` (the last tabs of the book) into the regular affidavits, in alphabetical position (in 2611: after `McHale Media`). In the copy, set the dates in col B of the five lines (rows 13-17) to the 15th of the billing month, set L7 (Billing Cycle) to the 15th and L9 (Billing Date) to the last day of the month. Do not change the rates or the two template tabs.
**Why:** Lee explained this on 2026-12-02. NKB has no lines in MASTER, so the first split test deleted last month's NKB tab as a tab with no lines and made no new one. November 2026 is a five-week broadcast month (Oct 26 - Nov 29), so Lee copied `NKB - 5 WEEK`.
**How to apply:** As part of the regular split: remove last month's NKB copy (name ends in `(2)`), then make the new copy from the correct template. Excel names the copy `NKB - 5 WEEK (2)`; keep that name.


## Replace affidavit lines: insert the new rows first, then delete the old rows
**Rule:** When you replace the lines of a tab, insert the new rows below the label row first, then delete last month's rows. After the split, examine the `FORD TALLY` pivot: its source must be the label row through the last line of `Impact Mktg BVFL`, and it must be refreshed. Its grand total must agree with the footer of that affidavit.
**Why:** `FORD TALLY` is a pivot table on the Impact BVFL affidavit (each spot title, the number aired, the gross). Lee refreshes it each month. In the first split test (2026-12-02) the script deleted the old rows first, the pivot source became the label row only (`A12:AC12`), and the refresh failed. Lee reported it.
**How to apply:** In each split. The same order protects other ranges that point at the lines (filter ranges, named ranges). Do not delete or move the `FORD TALLY` tab.


## Estimate header: do not overwrite typed text; Admerasia uses the Etere customer order ref
**Rule:** (1) On a kept tab, do not replace a typed Estimate header (the cell to the right of the `Estimate` label) with `=O13`. Set the formula only when the cell already holds a formula or is empty. (2) For Admerasia, the Estimate header is the Etere customer order ref (`CONTRATTITESTATA.CUSTOMERREF`, for example `07-MD10-2611VT`). (3) For Admerasia, the comments box is the Etere contract note (`NOTE`) with each piece on its own line (Ref, Campaign, Campaign Period, DMA, restrictions); split an old one-line note at the semicolons.
**Why:** Lee stated (2) and (3) on 2026-12-02. In the first split test the script set `=O13` on every tab with an estimate and overwrote typed headers on 12 kept tabs (for example `Est 73, Order 32063` became `73`); they were restored from the earlier copy. On the same day `CUSTOMERREF` was equal to the text Lee typed last month for Crispin, Daviselen, Flowers, Gauger and H&L, so it is a probable source for other agencies also; Lee has confirmed it for Admerasia only.
**How to apply:** In each split. New Admerasia tabs get the customer ref and the note from Etere, not the values of the tab they were copied from.


## Estimate header comes from the Etere customer order ref (all clients)
**Rule:** The Estimate header of an affidavit is the Etere customer order ref (`CONTRATTITESTATA.CUSTOMERREF`) for the contract of the tab. Use the estimate from the lines (`=O13`) only when Etere has no customer ref. Do not overwrite text that Lee typed on a kept tab.
**Why:** Lee confirmed on 2026-12-02 that the customer order ref is the better source ("a better gauge"), for all clients and not only Admerasia. Where the value in Etere is not what the header must show, Lee corrects it and reports back, so the source can be corrected.
**How to apply:** In each split, for new tabs and for tabs with a new contract number. This replaces rule (2) of the lesson before this one, which named Admerasia only.


## Ntooitive customer order ref is client coding - use it exactly
**Rule:** For Ntooitive (LA Care Health Plan) the Etere customer order ref is a code that the client asked for, for example `Crossings TV - TV - LAC` and `Crossings TV - TV - DNSP`. Put it in the Estimate header exactly as Etere has it. Do not "correct" it to agree with the estimate in the lines (`LACC`).
**Why:** Lee confirmed on 2026-12-02 that `LAC` is correct after it was reported as a possible truncation.
**How to apply:** In general, a customer order ref that looks unusual is not an error by itself. Report it one time; after Lee confirms it, do not report it again.


## Admerasia tab names use the advertiser: McD or SMG
**Rule:** Name an Admerasia tab for its advertiser, not always `McD`. Bill code `Admerasia Inc.:McDonald's` gives `Admerasia - McD ...`; bill code `Admerasia Inc.:Seoul Medical Group` gives `Admerasia - SMG ...` (for example `Admerasia - SMG 1SE 2610`, `Admerasia - SMG 2SE 2610`). Get the advertiser from the part of col A after the colon. The advertiser header (L3) must agree with it.
**Why:** Lee reported on 2026-12-02 that the first split test named the two Seoul Medical Group tabs (contracts 3066 and 3067) as `McD`, because the names came from a McDonald's sibling tab. Lee renamed them by hand.
**How to apply:** In each split, when a new Admerasia tab gets its name. The customer order ref also shows the advertiser (`01-SMG-2610VT` against `07-MD10-2611VT`). Lee confirmed the name pattern on 2026-12-02: `Admerasia - <advertiser> <order number><market letters> <YYMM>`, with the number and the YYMM from the customer ref (`01-SMG-2610VT` gives `SMG 1SE 2610`), so the split makes the name without a sibling tab. Market letters seen: `SE`, `SF`, `DC`. Add a language letter after the market (`c` for a `CT` ref, `v` for a `VT` ref) only when two tabs would get the same name without it, for example `1DCc` and `1DCv`; Lee confirmed on 2026-12-02 that the letter is there only to tell the two apart. A new Admerasia advertiser gets its own short code; ask Lee for it.


## EDI invoice tabs have row height 15
**Rule:** An affidavit that is billed as an EDI invoice keeps row height 15 on its spot rows, not 45. BVK is an EDI client. This is an exception to the lesson "Affidavit row heights: regular 45, Worldlink 15".
**Why:** Lee reported on 2026-12-02 that the first split test set the BVK tab to 45 with the other regular tabs.
**How to apply:** In each split, when the row heights are set. The list of EDI clients is the set of EDI templates in the control room app: `ctv-orderentry/data/edi_templates/*.json` (Lee named this source on 2026-12-02). Each template has `etere_customer_ids`, `advertiser_match` and `market_match`; a tab is EDI when the Etere customer of its contract is in a template (and the advertiser and market agree where the template gives them). Read the templates each month; do not keep a copy of the list. On 2026-12-02 there were 20 templates: BVK UC Davis Health, Copacino Sound Transit, Crispin (MMI) BAAQMD, Davis Elen (DC McD, LA McD, WA McD, SoCal Toyota), H&L Partners Toyota (CVC, SFO), Hyphen (CDPR, SCVH), iHeart CDPR, Ocean Media BetMGM, OpAD NYSDOH, PMX Penn National, Pulsar c/o MediaSol, RPM (Muckleshoot, TVC CVC, TVC SFO), TCAA. Check: in the October lines of the 2611 book, all 15 airtime tabs of these clients had row height 15. Two exceptions, stated by Lee on 2026-12-02: (1) A production (`PROD`) tab is always 45, also for an EDI client (for example `HL Toyota PROD`); Lee adjusts it by hand if necessary. (2) `RPM Muckleshoot` is EDI but is also sent as a PDF, so it is 45. RPM Thunder Valley is EDI only and is always 15 (Lee confirmed on 2026-12-02).


## Regular Dallas (The Asian Channel) tab: orange tab colour, first of the affidavits
**Rule:** A regular (not Worldlink) affidavit for the Dallas market uses The Asian Channel invoice template; that part of the first split test was correct. In addition: (1) name the tab `TAC - <client>` (in 2611: `TAC - DART`, contract 3252; the split named it `TAC - Dallas 3252`). (2) Set the tab colour to orange/yellow (`FFC000`). (3) Move the tab to the start of the affidavit tabs: after `MASTER` and after the pink demand-billed tabs when there are some (in 2611: after `CA Black Media`, `ACM Airtime`, `ACM PROD`).
**Why:** Lee stated this on 2026-12-02. The colour and the position make the tab easy to see for Katherine, who makes the invoices, because this one is a different invoice (The Asian Channel, not Crossings TV). Lee filled in the address block by hand.
**How to apply:** In each regular split, for each DAL tab. The payment address block on the copied template must be The Asian Channel block, not the Crossings TV block; report the tab to Lee for the address check.


## Daviselen comments: Etere contract note, one piece per line
**Rule:** For each Daviselen tab (McD and SoCal Toyota), the comments box is the Etere contract note (`CONTRATTITESTATA.NOTE`, key `ID_CONTRATTITESTATA` = contract number) with each piece on its own line: Order, CLIENT, PRODUCT, ESTIMATE, CPE. Split at semicolons and at line breaks. This is the same rule as for Admerasia.
**Why:** Lee stated this on 2026-12-02. In the first split test, the five new Daviselen tabs kept the comments of the tab they were copied from: one line with semicolons, and with last month's order and estimate (for example Order 31899 / estimate 1500 on the tab for estimate 1514). The Etere notes for the November contracts already had one piece per line and the correct order numbers.
**How to apply:** In each split, for new and kept Daviselen tabs. Always take the text from Etere for the contract of the tab; do not reformat the old text in the tab, because it can be for a different order.


## Daviselen tab names: market, advertiser, estimate
**Rule:** Name a Daviselen tab `Daviselen <market> <advertiser> <estimate>`, for example `Daviselen DC McD 73`, `Daviselen SoCal Toyota 1514`, `Daviselen WA McD 57`. The estimate is in the Etere customer order ref (`Est 57, Order 32893`). Do not use the fallback name `Daviselen <contract>` when the client has sibling tabs with a different advertiser or market.
**Why:** In the first split test (2026-12-02) the Western Washington McDonald's order (contract 3184, estimate 57) got the fallback name `Daviselen 3184`. Lee approved the rename to `Daviselen WA McD 57`.
**How to apply:** In each split, when a new Daviselen tab gets its name. Market words seen: `DC` (WDC), `SoCal` (LAX), `WA` (SEA).


## Gauger Shea Homes tab names: `Gauger Shea <order number>`
**Rule:** Name a Gauger + Associates / Shea Homes tab `Gauger Shea <order number>`, for example `Gauger Shea 90658` and `Gauger Shea 90659`. The order number is the estimate in col O of the lines; it is also in the Etere customer order ref (`Order 90658`).
**Why:** Lee changed the Gauger tab names to this format on 2026-12-02 during the final pass of the 2611 test book.
**How to apply:** In each split, when a Gauger Shea Homes tab gets its name; rename a kept tab that has an older name format.


## Airtime affidavit comments come from the Etere contract note; production tabs keep the standard text
**Rule:** For an airtime (not production) affidavit, the comments box is the Etere contract note (`CONTRATTITESTATA.NOTE`, key `ID_CONTRATTITESTATA` = contract number). A production (`PROD`) tab has no contract; it keeps the standard production text ("The above charges are for production only...").
**Why:** Lee stated this on 2026-12-02 for the H&L Partners Toyota tabs: "for airtime (non production) the notes field from Etere is what we want". In the first split test the two 13938 tabs showed `Toyota_2026 September ACM TV` from an old tab; Etere had `Toyota_2026 November ACM TV`. Lee corrected them by hand.
**How to apply:** In each split. Write each piece of the note on its own line: split at semicolons and at line breaks, and leave no semicolons. A new tab must never keep the comments of the tab it was copied from: in the 2611 test the three November IW Group CCA tabs had the comments of sibling orders, and Lee corrected them by hand. Confirmed by Lee for Admerasia, Daviselen, H&L Partners, IW Group (CCA), Intertrend CA Lottery and opAD ("if opAD has notes from Etere, those should be in the notes box"); Worldlink has its own lesson (MA and Tatari notes are traffic instructions and are not copied). Lee confirmed on 2026-12-02 that this is the general rule: every airtime affidavit gets the Etere contract note in its comments box, unless Lee gave a special rule for that client or tab. Special rules so far: Worldlink MA and Tatari tabs (comments not changed); Worldlink TAC tabs (note plus `THE ASIAN CHANNEL`); Imprenta PGE (manual); Intertrend CA Lottery (the IO notes are imperative - ask Lee if they are missing); production tabs (standard production text). When Etere has no note for a contract, leave the comments box empty; do not keep old text or the text of a sibling tab. Lee confirmed this on 2026-12-02 ("better to have no notes than the wrong notes"); Lee adds the text by hand where it is necessary.


## Harrah's tab names: `Harrah's NorCal` and `Harrah's PROD`
**Rule:** Name the Harrah's Northern California airtime tab `Harrah's NorCal` and its production tab `Harrah's PROD`. Do not put the contract number in the name.
**Why:** In the first split test (2611 book) the tabs got the fallback names `Harrah's 3231` and `Harrah's 3231 PROD`. Lee renamed them on 2026-12-02 during the final pass.
**How to apply:** In each split. In general, Lee's tab names are a short description of the client (and of the market, advertiser or estimate when one client has more than one tab). `<name> <contract>` is the last fallback only; for a direct client with one airtime tab, a short client name is better than the contract number.


## Production invoice lines use the format of the SAMPLE PRODUCTION INVOICE line
**Rule:** Each line of a production (`PROD`) tab must have the cell formats of the line on the blue template tab `SAMPLE PRODUCTION INVOICE` (row 13, cols A-AC). Copy the formats of that row onto each line of the PROD tab (paste formats only; keep the values). Do not change the template tab.
**Why:** Lee stated this on 2026-12-02. In the first split test the PROD lines kept the formats of the MASTER rows. Compared with the sample line, two columns were different: col B was `m/d/yy` (sample: `mmm-yy`, shows `Nov-26`) and col U was `0` (sample: accounting `$` format). All other formats were equal (Calibri 11, centre, wrap text, no fill, no borders). `ACM PROD`, which Lee made by hand, agrees with the sample.
**How to apply:** In each split, after the PROD lines are placed. (1) Row height stays 45 on production lines (confirmed by Lee on 2026-12-02); do not copy the 50.25 of the sample line. (2) Confirmed by Lee on 2026-12-02: on each production line, clear the data in cols D, E, F, G, I and J (day, time in, time out, length, air time, language). The split lines had values there from MASTER, for example `BILLING LINE` in col I. Clear the contents only; keep the formats. Do not clear these columns in MASTER.


## Impact Big Valley Ford affidavit has row height 15
**Rule:** The spot rows of `Impact Mktg BVFL` (Impact Marketing / Big Valley Ford) have row height 15, not 45. This is a fixed exception to the lesson "Affidavit row heights: regular 45, Worldlink 15"; it is not an EDI client.
**Why:** Lee stated this on 2026-12-02 during the final pass of the 2611 test book. The tab has many lines (344 in November) and is the source of the `FORD TALLY` pivot.
**How to apply:** In each split, when the row heights are set. Exceptions to 45 so far: EDI tabs (15, but not `RPM Muckleshoot`), `Impact Mktg BVFL` (15). Other tabs that were at 15 in the October book are not exceptions until Lee names them.


## Imprenta PGE: prebilled order, DONT MAIL / MAIL THIS tabs - a known difference, not a discrepancy
**Rule:** Do not automate the Imprenta PGE tabs and do not report their totals as a discrepancy. Imprenta places an order for some months and is prebilled for the full order. Imprenta does not want an affidavit each month, but Crossings TV must count the revenue each month. Lee marks the lines: "dont bill this month" for most months, and "do bill this month" for the month in which Imprenta wants the affidavit. (1) A "dont bill" month: Lee makes an affidavit copy for Katherine only (tab name has `DONT MAIL`); it is not sent to the client. (2) The "do bill" month: Lee collects the lines of all the months before it into one affidavit that is sent to the client (tab name has `MAIL THIS`). Only the lines of the billing month go to CLEANED, in both cases.
**Why:** Lee explained this on 2026-12-02. November 2026 is a "do bill" month, so the 2611 book has a full invoice with lines from earlier months. Its total is larger than the Imprenta lines in CLEANED and larger than the eligible November lines in MASTER. That is correct.
**How to apply:** In each split, place the billing-month lines of Imprenta as for other clients, then report the Imprenta tabs to Lee as a manual step; Lee makes the DONT MAIL / MAIL THIS split by hand. In an end check of the book (tabs against CLEANED, MASTER or Etere), compare only the billing-month lines for Imprenta and state the difference as expected. The mark is a PKG billing line (col N = `PKG`, col I = `BILLING LINE`, rate 0) whose col H is `DON'T BILL THIS MONTH` or `SEND BILL THIS MONTH`; there is one for each contract and month.
**Example (2611 book, as Lee finished it on 2026-12-02):** Contract 3167 (TS 26Q4) had `SEND BILL THIS MONTH`; contract 3185 (WS 26Q4) had `DON'T BILL THIS MONTH`. (a) `Imprenta PGE- TSQ4 DONT MAIL`: the November lines of 3167 with the PKG mark line at the top (85 lines, gross 1,882.35); the header has the text `DO NOT SEND IMPRENTA A BILL THIS MONTH - OK TO MAKE AN INVOICE FOR ACCOUNTING PURPOSES BUT I WILL NOT MAIL`; this tab goes to CLEANED. (b) `Imprenta PGE- TSQ4 MAIL THIS`: the October and November spot lines of 3167 together (36 + 84 = 120 lines, gross 2,705.88), no PKG mark line, and the prebill number (`2610-505`) in row 1 to the right of the `Affidavit` label; this tab goes to the client and does not go to CLEANED. (c) `Imprenta PGE- WSQ4 DONT MAIL`: the November lines of 3185 with the mark line (61 lines, gross 2,352.94); goes to CLEANED. So a contract in its "send bill" month gets two tabs (DONT MAIL for the month, MAIL THIS for the full order), and a contract in a "don't bill" month gets one DONT MAIL tab. Do not automate the MAIL THIS tab without Lee's approval: the lines of the earlier months are not in the MASTER of the billing month, and the prebill number comes from Lee.


## The CLEANED tab is Lee's progress marker during the final pass
**Rule:** During the final pass, Lee moves the `CLEANED` tab along the affidavit tabs to mark the last tab that is checked. Do not report its position as an error and do not move it back. Lee returns it to its usual position at the end.
**Why:** On 2026-12-02 the position of `CLEANED` between two Imprenta tabs was reported to Lee as a possible accident. Lee explained that it is on purpose.
**How to apply:** When you read or write a book that Lee is working on: find tabs by name, not by position, and do not use the position of `CLEANED` to decide which tabs are affidavits. The tabs before `CLEANED` are the ones Lee has checked; this is useful if Lee asks what is left.


## Intertrend CA Lottery: gross and net must agree exactly with the amounts on the IO
**Rule:** For Intertrend Communications / California State Lottery, the gross and the net on the affidavit must be exactly the amounts that the client's order (IO) gives for the month, even when they are not mathematically consistent (gross x 0.85 is not exactly the net). The amounts for each month are in the Etere contract note, for example `November: Net $3,240 / Gross $3,811.80.` and `December: Net $3,635 Gross $4,276.47.` When the totals from the lines are different from the IO amounts, Lee sets the affidavit totals by hand and adds a note on the affidavit that the totals were manually generated.
**Why:** Lee explained this on 2026-12-02. Intertrend uses a system in which they enter net rates that are not grossed up, so their gross is rounded differently. In the 2611 book, contract 3250 (Est 31, Order 802): the 20 paid lines at 190.588235 give gross 3,811.76 and net 3,240.00; the IO says gross 3,811.80 (190.59 x 20). The net agreed; the gross was 0.04 low.
**How to apply:** In each split, for each Intertrend CA Lottery tab: read the amounts for the billing month from the Etere note and compare them with the footer (Subtotals col P and Net Amount Due). If they are equal, do nothing. If they are different, report the tab and the difference to Lee as a manual step; do not change rates or totals. The IO notes are imperative: Katherine copies them from the comments box onto the invoice. If a CA Lottery contract has no note in Etere, or the note does not give the net and gross for the billing month, ask Lee for the notes; do not leave the comments box empty or with old text.
**How Lee finishes the tab (2611 book, `Intertrend 3250`, read on 2026-12-02):** (a) Spot rows: row height 15. (b) Col Q: the header in the label row is changed from `Make Good` to `Program`, each line has `=K<row>` (the show, because col K is hidden), and the column is made wider (about 26; col H about 38.6). (c) Footer: Subtotals col P is the typed IO gross (`3811.8`, not the SUM formula); Net Amount Due col P is the typed IO net (`3240`); Agency Commission col P is `=<gross cell>-<net cell>`; the text `Manual calculation` is in col Q of the Subtotals row and of the Agency Commission row. The col L SUM formula stays. (d) Comments box: the notes from the IO, one piece per line (same text as the Etere note). The rates in the lines are not changed.
Lee approved on 2026-12-02 that the split does these steps. (a), (b) and (d): always, on each Intertrend CA Lottery tab. (c): only when the natural totals are different from the notes. Compare the footer as the normal formulas calculate it (Subtotals = SUM of col P, Net Amount Due = gross less 15%), rounded to cents, with the net and gross that the notes give for the billing month. If both agree, keep the normal formulas (subtotal, commission, net) and add no `Manual calculation` text. If the gross or the net is different, set the totals as in (c) and report the tab and the difference to Lee. This replaces the earlier instruction in this lesson to report only and not change totals. Never change the rates in the lines.


## IW Group Lexus tabs: fill the BONUS SPOTS / PAID SPOTS box
**Rule:** Each `IW Group Lexus ...` tab has a small yellow box below the comments: col O has the labels `BONUS SPOTS` and `PAID SPOTS`, and col P has the counts for the month. After the split, fill col P: bonus = the number of lines with col N = `BNS`, paid = the number of lines with col N = `COM`. This box is for Lexus only. Lee confirmed on 2026-12-02 that it is a simple count of `COM` and `BNS` lines; a makegood line is counted by its type like any other line.
**Why:** Lee asked for this on 2026-12-02. In the first split test the boxes kept the counts of last month or of the tab they were copied from (for example bonus 8 / paid 36 on four tabs).
**How to apply:** In each split, for each Lexus tab (find the box by its labels; a new tab gets the box from its sibling). The prototype writes `=COUNTIF(N<first>:N<last>,"BNS")` and `=COUNTIF(...,"COM")`, so the counts stay correct if Lee removes a line. Check that bonus + paid = the number of lines; if not (another line type in the tab), stop and report it to Lee. Script: `scripts/affidavit_split_prototype/lexus_tally.ps1`.


## McHale Media (Kingdom of God): row height 15, Market "National", fill cols I and O
**Rule:** The `McHale Media` tab (bill code `McHale Media:Kingdom of God`, weekly paid programming in nine markets, PRG lines, no contract number) is finished like this: (1) spot rows at row height 15; (2) the Market header (L8) is `National`; (3) on each line, col I (Aired) gets the scheduled time in of that line (the value of col E; PRG lines have an empty col I in MASTER); (4) on each line, col O (Est.) is `=AC<row>`, so the market of the line is visible (col AC is hidden on the affidavit); (5) the Estimate header stays as typed (`Kingdom of God Leased Airtime`).
**Why:** Lee stated this on 2026-12-02 ("I do something special with McHale") and saved the finished tab in the 2611 test book: 45 lines, five Sundays x nine markets (CMP, CVC, HOU, LAX, MMT, NYC, SEA, SFO, WDC). The October tab in the original book had the same layout, with `=E<row>` in col I.
**How to apply:** In each split, for this tab. Exceptions to row height 45 so far: EDI tabs (not `RPM Muckleshoot`), `Impact Mktg BVFL`, Intertrend CA Lottery, `McHale Media`. The light blue shading by market stays on this tab (confirmed by Lee on 2026-12-02), as on other multi-market tabs.


## Ntooitive (LA Care Health Plan): the invoice reference format and the LOB key
**Rule:** Ntooitive asked that each invoice/affidavit for LA Care Health Plan has a reference in this format: `Vendor Name - Tactic - Line of Business`, for example `Crossings TV - TV - CRC`. The tactic for Crossings TV is `TV`. The Line of Business (LOB) codes are: Brand = `BRN`; CRC = `CRC`; DSNP (Medicare) = `DSN`; LACC (Open Enrollment) = `LAC`; MCLA (Medi-Cal) = `MCL`. This reference is what goes in the Estimate header (it is the Etere customer order ref for the contract).
**Why:** Lee gave the client's instruction (a message from Ntooitive to Katherine) on 2026-12-02. Their finance team uses the reference to track invoices against campaigns. This is why the reference shows `LAC` when the estimate in the lines is `LACC`.
**How to apply:** In each split, for each Ntooitive LA Care tab: take the customer order ref from Etere and check that its last part is one of the five codes. If it is not (on 2026-12-02 Etere had `Crossings TV - TV - DNSP` for the Medicare contract; Lee confirmed that this is wrong: the plan name is `DSNP`, not `DNSP`, and the reference must be `Crossings TV - TV - DSN`, as in the client's key. Lee corrected the affidavits by hand. The tab name `Ntooitive LAHCP DNSP` and the Etere ref have the same letter error), report it to Lee one time; do not change it without Lee's decision. This adds to the lesson "Ntooitive customer order ref is client coding - use it exactly". Lee stated on 2026-12-02: always refer to a line of business by its three-letter code (`DSN`, not `DSNP` or `DNSP`; `LAC`, not `LACC`). Use the three-letter code in the Estimate header and in the tab name (for example `Ntooitive LAHCP DSN`, `Ntooitive LAHCP DSN PROD`). If the Etere customer order ref ends in a longer form, write the three-letter code and tell Lee, so the ref in Etere can be corrected.


## RWNYC row height 15; a production tab has the same address header as the airtime tab of the client
**Rule:** (1) The spot rows of the `RWNYC` airtime tab have row height 15. (2) The header block of a production (`PROD`) tab (client, contact, address, phone, email) is the same as the header block of the airtime tab of the same client. Copy it from the airtime tab when the PROD tab is made.
**Why:** Lee stated both on 2026-12-02 during the final pass of the 2611 test book. `RWNYC PROD` was a new tab and did not have the address block of `RWNYC`; Lee added it by hand.
**How to apply:** In each split. Exceptions to row height 45 so far: EDI tabs (not `RPM Muckleshoot`), `Impact Mktg BVFL`, Intertrend CA Lottery, `McHale Media`, `RWNYC`. A production tab stays at 45. When a client has no airtime tab in the month, report the PROD tab to Lee for the address.


## RPM Muckleshoot: col H is wider
**Rule:** On the `RPM Muckleshoot` tab, col H (the spot name) must be wide enough to show the full spot names. Lee set it to about 42.3 in the 2611 test book (it was about 34.6). A kept tab keeps its column widths; do not make col H narrower in the split.
**Why:** Lee stated this on 2026-12-02 during the final pass. This affidavit is sent as a PDF and as EDI, so its appearance matters (it is also the EDI exception at row height 45).
**How to apply:** In each split: do not change column widths on kept tabs. In general, after the lines are placed, a col H that cuts off spot names is a thing to report to Lee; do not set widths on other tabs without Lee's rule for that tab.


## Row height 15 when every spot name fits on one line
**Rule:** On a regular airtime tab, set the spot rows to row height 15 when the full spot name (col H) of every line fits in the column without word wrap. If one or more names need wrap, the tab stays at 45. Example: `San Joaquin County` in the 2611 test book (Lee set it to 15).
**Why:** Lee stated this on 2026-12-02. It is the reason why many non-EDI tabs were at 15 in the October book (for example `Sac RT`, `Snoqualmie Casino`, `Sac Water`): the rows are tall only to show long spot names.
**How to apply:** In each split, after the lines are placed and before the row heights are set. A way to test it in Excel automation: with wrap text on in col H, autofit the spot rows and read the heights; if no row is taller than one line (about 15), set the tab to 15, if not set 45. Do not make col H wider to get a fit. The rules for named tabs are applied after this test and win over it: EDI tabs 15; `RPM Muckleshoot` 45; production tabs 45; `Impact Mktg BVFL`, Intertrend CA Lottery, `McHale Media` and `RWNYC` 15. Interpretation (not confirmed by Lee): the test is for the tab as a whole, not line by line, so all the spot rows of a tab have the same height.


## TCAA comments: Etere note for the estimate tabs; short typed text for the sponsorship tabs
**Rule:** (1) A TCAA Toyota estimate tab (for example `TCAA Toyota 9716`) gets the Etere contract note in the comments box, as in the general rule (for November 2026: `NOV26 Asian Cable` / `CPE WWDTA/Asian/9716`). (2) The two sponsorship tabs keep Lee's short text and do not get the Etere note: `TCAA Toyota FHM` = `Filipino Heritage Month`; `TCAA Toyota Diwali` = `Diwali Sponsorship`. This is a special rule that wins over the general rule.
**Why:** Lee stated this on 2026-12-02. In the first split test `TCAA Toyota 9716` still had October's text for estimate 9715. For the sponsorship contracts (3073, 3074) the Etere note is a long line about the full flight schedule; Lee said the shorter version is better.
**How to apply:** In each split. In general, when a kept tab has short text that Lee typed and the Etere note is different, show Lee both texts the first time; after Lee decides, record it for that tab.


## The Vida Agency: one tab for each order, two emails, commission only where the order has it
**Rule:** (1) Name a Vida tab `The Vida Agency - <advertiser short name>`: `The Vida Agency - PSE` (Puget Sound Energy, contract 3172) and `The Vida Agency - WAHBE` (WA Health Benefit Exchange, contract 3254). The short name is in the Etere contract code (`Vida PSE 2610`, `Vida WAHBE 2611`). (2) The header has two email lines (rows 10 and 11, label `Email` in col B): `accounting@thevidaagency.com` and `ryann@thevidaagency.com`; the address is `401 2nd Ave S, Ste 560`, Seattle. (3) The footer follows the order: the WAHBE order has agency commission (the row `Agency Discount`, 0.15, then Net Amount Due); the PSE order has no commission, so its commission row is empty, Net Amount Due is equal to the gross, and the comments box says `Puget Sound Flex` / `Agency order, no commission`.
**Why:** Lee stated this on 2026-12-02. In the first split test the tabs were `The Vida Agency` and `Vida 3254`, both from one sibling, with one email and the same footer.
**How to apply:** In each split. The lines show which case applies: on the PSE lines col T (broker fees) is 0 and col V (net) is equal to col P (gross); on the WAHBE lines col T is 15% of col P. Both orders have `Agency` in col Z, so col Z does not decide it. In general, for an agency tab: if col T is 0 on all paid lines, do not show a commission in the footer, and tell Lee. Etere has no note for contract 3172, so its comment text comes from Lee.
**Third Vida tab (Lee's update, same day):** the production tab is `Vida WAHBE PROD` (contract 3254). Its header is the same as the airtime tabs (contact Ryann Anderson, the Seattle address, the two emails). When one order has an airtime tab and a production tab, the Estimate headers tell them apart: `Phase 1 Airtime` on the airtime tab and `Phase 1 PRODUCTION CHARGES` on the production tab (`<customer ref> Airtime` / `<customer ref> PRODUCTION CHARGES`). This production invoice has agency commission: its line has col T = 15% of col P (gross 3,176.47, net 2,700.00), and the footer has the `Agency Discount` row (0.15) and Net Amount Due. So the col T check applies to production tabs also: most production tabs are billed net with no commission row, but when col T is not 0 on the production line, show the commission row. In that case the standard production text ("All production charges are billed as NET. No agency discounts are given...") is not true for the tab; report it to Lee.


## Footer commission must agree with the commission in the lines (all affidavits)
**Rule:** If the lines of an affidavit have commission taken (col T, broker fees, is not 0), the footer must have the commission filled in: the commission row (`Agency Commission` or `Agency Discount`, rate in col O, amount in col P) between Subtotals and Net Amount Due, and Net Amount Due = gross less commission. If col T is 0 on all lines, the footer shows no commission and the net is equal to the gross. This is for airtime tabs and production tabs.
**Why:** Lee stated this as a general rule on 2026-12-02: "This is a big thing I miss sometimes doing manually." A new tab gets its footer from the tab it was copied from, so the footer can be wrong for the order (The Vida Agency: one order with commission, one without, and a production invoice with commission).
**How to apply:** In each split, set the footer of each tab from its lines: sum col T; if it is not 0, write the commission row (rate = sum of col T / sum of col P, normally 0.15) and report a rate that is not 0.15. Then run the check for every regular tab: sum of col T on the lines = commission amount in the footer (to the cent), and give Lee the list of tabs that do not agree. An expected difference: Intertrend CA Lottery when its totals are set by hand from the IO (0.04 in the 2611 book). The check is also useful by itself, before Lee starts the final pass and again at the end.


## Production tab comments: remove the "billed as NET" part when commission is taken
**Rule:** The standard production text has two parts: (1) `The above charges are for production only.  Airtime charges, if any, are under separate invoice.` and (2) `All production charges are billed as NET.  No agency discounts are given on production charges`. If the production invoice takes commission (col T is not 0 on its lines, so the footer has a commission row), remove part (2) and the empty line before it; keep part (1). If it takes no commission, keep both parts.
**Why:** Lee stated this on 2026-12-02 after the text on `Vida WAHBE PROD` was reported: that invoice takes 15% commission, so part (2) was not true for it. Lee removed the second half by hand.
**How to apply:** In each split, when a production tab is made, after the footer commission is set from the lines.


## End check against Etere: interview segment lines are not aired spots
**Rule:** When the end check compares a tab with the aired spots in Etere, a line for an interview segment (for example `4x Mandarin Interview Segment`, length 0, quantity in col L more than 1, one flat rate) is not an aired spot. Etere has the contract line, but no aired spot for it, so the tab has more lines and more money than the Etere spot count. This is an expected difference, not an error. Compare the aired spots only, and state the interview lines separately.
**Why:** In the 2611 end check (2026-12-02), `The Vida Agency - WAHBE` (contract 3254) showed 88 lines, $5,700.59 against 86 Etere spots, $2,730.00, and it was reported as a possible rate problem. The 86 spots agreed exactly; the difference was two interview lines on Etere line 88327 (one paid, $2,970.59 gross / $2,525.00 net, quantity 4; one bonus at $0). Lee confirmed that they are interviews.
**How to apply:** In each end check: lines with length 0, or with an Etere line number that has no aired spots in the period, go in a separate "flat charge" group. The opposite case is also expected: an interview that aired at $0 can be in Etere and not in the logs (in 2611: `Ntooitive LAHCP LACC`, contract 3264, `Interview - Korean` and `Interview - Mandarin` on 11/26). Lee said on 2026-12-02 that these lines can be left off the affidavit, because the time of an interview is not important; the comments box must have the Etere note line that names the interviews (`Includes Interviews in Mandarin and Korean`). Also: footer col L is the SUM of the quantities, so it can be larger than the number of lines.


## End check: items Lee confirmed as correct (do not report again)
**Rule:** In the end check of a book, do not report these as problems: (1) `IW Group Lexus` tabs with `Includes Make goods` in the comments box when the tab has no line marked as a makegood in col Q. (2) `Snoqualmie Casino`: an empty Estimate header (Etere has `Entertainment 2026`) and comments that are the traffic information text with dates of an earlier month.
(3) A regular Dallas tab (`TAC - DART`) with the Crossings TV payment address block (901 H Street, Sacramento): this is correct; do not change the block and do not ask for an address check on it. (4) An empty Estimate header: an order does not always have an estimate, so blank is correct (in 2611: `Harrah's NorCal`, `TH Media - EQC`, `RWNYC PROD`). (5) An empty street address in the header: correct when the header has an email address (in 2611: the Ntooitive tabs, `RWNYC`, `RWNYC PROD`). Report a tab only when it has no address and no email.
**Why:** These were reported in the 2611 end check on 2026-12-02 (items 6 to 10). Lee looked at them and said they are fine.
**How to apply:** In each end check. Do not change these on kept tabs: keep Lee's Lexus comments and the Snoqualmie header and comments as they are. Lee did not give the reason, so do not extend this to other clients.


## Check after numbering and compile: CLEANED against the tabs
**Rule:** After Lee numbers the affidavits and compiles CLEANED with the macros, run `scripts/affidavit_split_prototype/cleaned_check.py` (read-only). It checks: (1) each affidavit tab has a number in D1, in the format `YYMM-NNN`, with no number used two times and no gap in the regular range; (2) CLEANED from row 7 down has each line of each tab one time (Worldlink, regular, demand-billed and NKB tabs), and no line that is not on a tab; (3) the five top rows of CLEANED (Cornerstone, Desert Media, WorldLink Long Form PI, the two Worldlink broker fee rows).
**Why:** Lee asked for a look after the compile of the 2611 book on 2026-12-02 ("I need you as my second set of eyes"). Result for 2611: 121 tabs numbered (2611-001 to 2611-116 in tab order, plus the 500 range), CLEANED 65,479 lines, $225,049.19, equal to the tabs line for line.
**How to apply:** Facts about the layout that the check uses: an Imprenta `MAIL THIS` tab is not compiled into CLEANED and keeps the prebill number of the order (`2610-505`); the 500 range in 2611 was `McHale Media` (2611-500), the NKB copy (2611-501), `ACM Airtime` (2611-505) and `ACM PROD` (2611-506); the two NKB template tabs are not affidavits. Cell A1 of many tabs holds an old email address of a different client (for example `kathleen.selness@chukchansigold.com` on the Admerasia tabs); it was the same in the October book, so it is not from the split. Lee decided on 2026-12-02: cell A1 must be empty on every affidavit ("it's a hidden cell ... it shouldn't be on any affidavit"). In each split, clear A1 on every affidavit tab (a tab with `Affidavit` in B1), also on new tabs copied from a sibling; in the end check, report any affidavit tab with text in A1. In the 2611 book 31 tabs were cleared with `scripts/affidavit_split_prototype/clear_a1.ps1`.
