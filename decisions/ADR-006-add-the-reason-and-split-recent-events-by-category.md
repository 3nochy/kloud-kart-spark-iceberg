# ADR-006: Add Finance's reason and split events by category, on the tables as they are

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Enoch Kumi Asamoah

## Context

Two requests arrived after the first build was working:

- **Adwoa:** most of her questions now look at the last 90 days, by day and by category.
- **Finance:** every corrected order line should say why it was corrected.

Both had to land on the existing tables without rebuilding two years of history. The facts that shaped the answer:

- Events have four categories, plus searches and unknown products, which have none. The months of the last 90 days, July to October 2026, hold 16.4 million events in 211 MiB.
- All 1,884 corrections are for orders placed in March 2026. Finance's file gives one of two reasons for each.
- Order lines are small: 96 MiB in 24 files, about 4 MiB a month.
- Iceberg can add a column or a partition field by changing only the table's description. Files already written keep their layout, and only new files use the new one.

## Decision

We add a `correction_reason` column to the order lines and fill it from Finance's file. We also split new event files by category as well as by month, and rewrite only the months that hold Adwoa's last 90 days. Order lines keep their monthly layout. `work/jobs/evolve_tables.py` makes both changes, and new namespaces get them through the same steps.

## Alternatives considered

Each layout was applied as it would be on the real table: the events from January 2026 were written in today's layout, the partitioning was changed, and only July to October were rewritten. Times are the median of three runs (`work/benchmarks/recent_partitions.py`).

| Layout of the last 90 days | Files | Average size | All categories, 90 days | One category, 90 days | One day |
|---|---|---|---|---|---|
| Today's: month | 10 | 21.1 MiB | 2.81 s, 36 MiB read | 1.02 s, 36 MiB read | 0.30 s, 4 MiB read |
| **Chosen: month and category** | 20 | 10.9 MiB | 2.34 s, 41 MiB read | **0.37 s, 5 MiB read** | 0.34 s, 14 MiB read |
| Day | 93 | 2.3 MiB | 2.79 s, 41 MiB read | 1.22 s, 47 MiB read | 0.22 s, 1 MiB read |
| Day and category | About 455, estimated | About 0.5 MiB, estimated | Ran out of memory while rewriting | | |

### Alternative A: Split by day and by category

- **How it would work:** One folder for each day and category, matching the wording of the request.
- **Why it is attractive:** Every question about a day or a category would read only its own files.
- **Why rejected:** Rewriting four months into about 455 files, 91 days by five categories, ran out of Spark's 4 GB of memory, because each open file holds a buffer. ADR-003 had already shown that tiny files make questions up to nine times slower.

### Alternative B: Split by day

- **How it would work:** Replace the month with the day.
- **Why it is attractive:** A question about one day reads 1 MiB instead of 4.
- **Why rejected:** Questions about one category got slower, from 1.02 to 1.22 s. Days are already found quickly, because every file is sorted by time.

### Alternative C: Leave the layout alone

- **How it would work:** Rely on the files being sorted by time.
- **Why it is attractive:** Nothing to rewrite, and nothing new to explain.
- **Why rejected:** Every question about one category read all 36 MiB of the 90 days. With the split, it reads 5 MiB and is almost three times faster.

### Alternative D: Keep the reasons in a separate table

- **How it would work:** Store Finance's file as a table and join it to the order lines when needed.
- **Why it is attractive:** No order line file would be rewritten at all.
- **Why rejected:** Finance asked for each line to say why. A join that people must remember to write would be forgotten in someone's report sooner or later.

### Alternative E: Split order lines by category too

- **How it would work:** The same change as for events.
- **Why it is attractive:** Both tables would be laid out the same way.
- **Why rejected:** A month of order lines is 4 MiB. Split four ways, every file would be about 1 MiB, and there is nothing to gain from reading less of a file that small.

## Consequences

- **What this buys:** On the curated table, a question about one category over 90 days fell from 1.52 to 0.68 s and reads 5 MiB instead of 36. Every corrected line now carries Finance's reason. The change took 4 minutes and rewrote 10 of 74 event files and 1 of 24 order line files.
- **What this costs:** The events table now holds two layouts, monthly files before July 2026 and monthly files by category after it. A question about one day reads more, 14 MiB instead of 4, because each file holds a month of one category, though it is still under half a second. October 2026 holds a single day, so its five files are tiny. A full rebuild now writes every month by category, in 369 files of 4 MiB instead of 74 of 19 MiB, and is slower to write:

  | After the change | Full rebuild | One month, December 2025 |
  |---|---|---|
  | Five files open in each task | 1,045 s, 1 run | 178 and 183 s |
  | **One file at a time, sorted by category first** | **912 s**, 1 run | **125 to 169 s**, median 148 s |
  | Before the change, for comparison (`runtime_report.md`) | 805 s, median of 3 | 112 s, median of 3 |

  Both targets still hold, with less room than before. Counted from command to exit, one month run took 183 s. Sorting by category also sends 4.1 GiB to disk while writing the events, against 0.15 GiB before.
- **What it costs the client if I am wrong:** Slower questions, not wrong ones. The layout can be changed again in the same way, without rewriting anything. A wrong reason would mislead an auditor, so the reasons are copied as Finance wrote them and checked line by line before publishing.
- **What would make me revisit this:** Adwoa asking mostly about single days, the number of categories growing past about 20, when each file would become too small, or a month run going over 160 seconds.

## What this survives

- **Running it twice.** The second run found nothing to change and rewrote no file.
- **Being stopped part-way.** The reasons are published only after their checks pass, and the rewrite of events is a single commit. Running the job again finishes the work.
- **The audit versions.** `before_corrections` and `after_corrections` still give GHS 6,359,239,344.68 and GHS 6,358,891,762.17, as before the change.
- **A full rebuild afterwards.** It gives exactly the same rows, with every month in the new layout. A test covers this.
- **Reprocessing an old month.** That month moves to the new layout and the others stay as they are.

Evidence: `work/evidence/evolve_tables.txt` and `work/evidence/recent_partitions.txt`.
