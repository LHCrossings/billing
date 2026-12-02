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
