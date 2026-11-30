# 243 — Counting joined results

A MySQL join returned 500 rows with more available. `N` could load the next page, but `M->` failed before sending a count. The fix for [#19](https://github.com/LuciusChen/clutch/issues/19) had put counting, filtering and sorting behind the same single-table check. Its tests covered joins with duplicate labels and navigation over a single table. A join with distinct labels fell between those cases.

Counting wraps the original result in a derived table and needs no source table or row key. The count command and its menu entry now check pagination eligibility and the projected column labels. The case-insensitive duplicate check from [099](099-derived-table-rewrite-capability-gates.md) still applies even when the user hides one of the columns in the grid. Filtering and sorting retain their existing rules.

The MySQL live regression uses two tables with an unmatched row in each. It jumps to the last joined row, checks the join's actual count, and rejects a count when the two labels differ only in case.
