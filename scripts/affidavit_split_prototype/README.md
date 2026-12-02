# Affidavit split prototype (first run: November 2026 book, 2611)

These scripts did the first pass of the monthly billing book on 2026-12-02.
They are one-off prototypes: the book path and the month (2611) are written in each script.
The rules they must follow are in `tasks/lessons.md`. Read that file first.

## Sequence for a month

Work on a copy of the book until Lee says to use the real file. Do not write while the book is open in Excel.

1. Worldlink: `wl_split.ps1` (SCRATCH lines into DD / MA / Tatari / TAC tabs), `wl_comments.ps1` (Etere notes), `wl_finish.ps1` (broker fees in CLEANED, empty SCRATCH).
2. Regular affidavits: `reg_plan.py` (plan from MASTER), `reg_split.ps1` (place the lines), then the follow-up fixes that are not yet in the split:
   `reg_rowheight.ps1`, `edi_rowheight.ps1`, `ford_fix.ps1`, `customer_ref.ps1`, `admerasia_ref.ps1`, `admerasia_comments.ps1`,
   `daviselen_comments.ps1` (general: tab name -> note lines), `prod_format.ps1`, `lexus_tally.ps1`, `clear_a1.ps1`.
3. NKB: copy the 4-week or 5-week template (manual step, see lessons).
4. Lee does the final pass, tab by tab. Record each correction in `tasks/lessons.md`.
5. End check before numbering: `final_check_collect.py` (tabs against MASTER and Etere).
6. Lee numbers the affidavits and compiles CLEANED with the macros.
7. Check after the compile: `cleaned_check.py` (CLEANED against the tabs, affidavit numbers).

## Result for 2611

Worldlink 30 tabs, 60,185 lines, $24,180.00. Regular tabs 5,289 eligible lines.
CLEANED 65,479 lines, $225,049.19, equal to the tabs line for line. 121 affidavits numbered.

## Before the next run

Put the rules from `tasks/lessons.md` into the split itself, so the follow-up fixes are not separate steps:
tab names, Estimate header from the Etere customer ref, comments from the Etere note, row heights,
footer commission from col T, production tab format, cell A1 empty, insert-before-delete.
