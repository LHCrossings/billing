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
