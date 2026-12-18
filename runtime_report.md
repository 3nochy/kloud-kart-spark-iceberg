# Runtime report

## Target

- Rebuild the full curated history in under 20 minutes.
- Reprocess one month in under 3 minutes without touching the others.
- Find where the analyst's current script stops working on her 2 GB laptop.
- Find out whether the work needs a cluster, today and at triple the volume.

## Summary

- **Full rebuild: target met.** It took 23 min 21 s at first and now takes 13 min 25 s.
- **One month: target met.** The slowest of nine runs took 142 s, against a target of 180 s.
- **The analyst's script fails at 3% of the history.** The same report in Spark finishes the full history in about 85 s.
- **What made the difference** was moving the events between tasks once instead of twice. Changing Spark's settings alone saved at most 7 seconds.
- **After Adwoa's change to category, both targets still hold, with less room.** The rebuild now takes 15 min 12 s and the slowest month 169 s. Questions about one category are twice as fast.
- **No cluster is needed, today or at triple the volume.** A single-machine tool, DuckDB, finished both on 2 CPUs and 2 GB.
- **At triple the volume, today's pipeline misses both targets.** A rebuild took 34 min 8 s and the slowest month 254 s.

## Method

- **Spark container:** the lab's `spark` service, fixed at 4 CPUs and 6 GB of memory, of which Spark has 4 GB.
- **Pandas container:** the lab's `pandas` service, fixed at 2 CPUs and 2 GB of memory with no swap.
- **What was timed in Spark:** the job's own time, from its first log entry to publishing. Nothing else ran at the same time.
- **What was timed in Pandas:** the analyst's script, unchanged, from container start to exit. A failed run is timed until it was killed.
- **Stage figures:** read from Spark's event logs, the same source as the Spark UI and history server, with `work/benchmarks/stage_report.py`.
- **Data:** exports generated for the same cohort at different scales. Scale 0.02 covers the same two years and promotions as the full history, with about 2% of the traffic.
- **Triple volume:** the lab's generator stops at twice the volume, so `work/benchmarks/make_triple.py` copies every event and order twice more with new ids. Each day and each sale is three times as busy, in 27,762 files.
- **DuckDB:** version 2.0.1, run inside the same two containers with the same limits.
- **Runs:** stated in each table. File caches were not cleared between runs.
- **Peak memory:** the operating system's highest recorded use for the process. In Pandas it was sampled about five times a second.
- **How to reproduce:** `work/benchmarks/pandas_baseline.sh 0.0275 3`, `work/benchmarks/tune_events.sh` and `work/benchmarks/file_layouts.py`. The comparison with DuckDB is `work/benchmarks/single_machine.sh`. Every Pandas run is in `work/evidence/pandas_baseline.csv`.

## Results

### Both targets

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Full rebuild | 3 | 13 min 25 s | – | 13 min 41 s | **Yes**, the target is 20 min |
| March 2026, has Finance's corrections | 3 | 108 s | – | 134 s | **Yes**, the target is 180 s |
| August 2025, about 96 small files a day | 3 | 124 s | – | 142 s | **Yes** |
| December 2025, the most order lines | 3 | 112 s | – | 126 s | **Yes** |

Counted from command to exit, which adds the time to start and stop Spark, the slowest month took 157 s.

After all of these runs, every column of every row in both tables was identical to what the first rebuild and the first month runs had produced (`work/evidence/rebuild_tuned.txt`, `work/evidence/reprocess_month_tuned.txt`).

### Where the analyst's script fails

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Scale 0.02 | 1 | 68 s | – | 68 s | Finished |
| Scale 0.025 | 1 | 67 s | – | 67 s | Finished |
| **Scale 0.0275** | 3 | 54 s | – | 56 s | **Finished, the largest that did** |
| **Scale 0.03** | 3 | 65 s | – | 71 s | **Killed, out of memory** |
| Scale 0.04 | 1 | 53 s | – | 53 s | Killed, out of memory |
| Full history | 3 | 42 s | – | 42 s | Killed, out of memory |

| Scale | Events loaded | Order lines loaded | Median peak memory | Exit code |
|---|---|---|---|---|
| 0.02 | 2,165,073 | 106,023 | 1,528 MiB | 0 |
| 0.025 | 2,701,380 | 133,211 | 1,828 MiB | 0 |
| 0.0275 | 2,970,515 | 146,387 | 1,964 MiB | 0 |
| 0.03 and above | Not reached | Not reached | Reached the 2,048 MiB limit | 137 |

The script survives up to scale 0.0275, about 3.0 million events. The full history has 107.9 million, **36 times more**. Every failed run stopped while handling events, before it reached the orders, and Docker recorded each one as killed for running out of memory.

### Why it fails

Measured on the 0.02 export with the same loading steps (`work/evidence/pandas_event_memory.txt`):

| Step | Peak memory |
|---|---|
| Before loading | 114 MiB |
| After reading every event file | 693 MiB |
| After joining them into one table | 1,359 MiB |

1. **It loads everything at once.** Events that take 78 MiB on disk take 1,157 MiB in memory, 15 times more, or 560 bytes per event.
2. **Joining the files needs a second copy.** Both copies exist for a moment, which roughly doubles the peak.
3. **It keeps columns it never uses.** Device, referrer, city, session id, event id, order id and app version make up 62% of the memory.
4. **The platform change makes the time column expensive.** Old event times have no time zone and new ones do, so Pandas cannot use its compact time format for the combined column. It becomes the largest of all, at 264 MiB.

At 560 bytes per event, the full history would need about 56 GiB just to hold the events, before any joining. That is an estimate from the small export, not a measurement.

### The same report in Spark

`work/benchmarks/analyst_report_spark.py` follows the analyst's logic exactly, mistakes included. On the 0.02 export its 74 rows match her script's output.

| Full history | Runs | Median | Worst | Peak memory | Result |
|---|---|---|---|---|---|
| Pandas, 2 CPUs and 2 GB | 3 | 42 s | 42 s | Reached the limit | Killed |
| Spark, 4 CPUs and 6 GB | 3 | 85 s | 94 s | 2,467 MiB | Finished |

| Spark's main steps | Tasks | Time | Shuffled | Spilled to disk | Slowest task against the median |
|---|---|---|---|---|---|
| Read all events, keep those in a promotion | 303 | 62 s | 0 | 0 | 31 times |
| Read all orders, keep those in a promotion | 9 | 8 s | 3 MiB | 0 | 1.2 times |

Spark finishes because each task reads part of the files, keeps only the rows inside a promotion and forgets the rest. Only 3 MiB ever has to move between tasks. Pandas holds every row and column at once.

This does not prove that a distributed tool is needed. Spark had three times the memory, and other single-machine tools can read in pieces too.

### One machine or a cluster

DuckDB did the same work with the same rules. Its tables were identical to Spark's on every row, at both volumes.

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| **Today:** report, DuckDB, 2 CPUs and 2 GB | 3 | 16 s | – | 16 s | No target |
| Today: report, DuckDB, 4 CPUs and 6 GB | 3 | 10 s | – | 12 s | No target |
| Today: report, Spark | 3 | 85 s | – | 94 s | No target |
| Today: clean-up, DuckDB, 2 CPUs and 2 GB | 1 | 7 min 42 s | – | 7 min 42 s | Yes |
| Today: clean-up, DuckDB, 4 CPUs and 6 GB | 4 | 3 min 51 s | – | 3 min 53 s | Yes |
| **Triple:** report, DuckDB, 2 CPUs and 2 GB | 3 | 28 s | – | 82 s | No target |
| Triple: report, DuckDB, 4 CPUs and 6 GB | 3 | 42 s | – | 48 s | No target |
| Triple: report, Spark | 3 | 176 s | – | 216 s | No target |
| Triple: clean-up, DuckDB, 2 CPUs and 2 GB | 1 | 23 min 39 s | – | 23 min 39 s | **No** |
| Triple: clean-up, DuckDB, 4 CPUs and 6 GB | 3 | 19 min 28 s | – | 27 min 17 s | **Not reliably**, two runs of three |
| Triple: full rebuild, Spark | 1 | 34 min 8 s | – | 34 min 8 s | **No** |
| Triple: one month, Spark, three months | 1 each | 250 s | – | 254 s | **No**, the target is 180 s |

The machine was faster in the evening than in the afternoon, so these medians mix two speeds. The fairest comparison is the rebuilds run one after another on the same evening:

| Same evening, 4 CPUs and 6 GB, 1 run each | Today | Triple | Growth | Temporary files, today | Temporary files, triple |
|---|---|---|---|---|---|
| Spark, publishing Iceberg tables | 691 s | 2,048 s | 3.0 times | 2.6 GiB | 17.1 GiB in total |
| DuckDB, writing plain files | 165 s | 857 s | 5.2 times | None seen | 7.1 GiB at its largest |

- **DuckDB is faster, but slows down sooner.** Its lead fell from 4.2 times to 2.4 times. At triple volume a month no longer fits in its memory, so it sorts through temporary files, which probably explains most of the extra time.
- **Spark grows in step with the data.** Its four CPUs were busy about 97% of the time at triple, so it is limited by processing power, not by a few slow tasks.
- **The two did not do equal work.** Spark also drafts, checks and publishes tables that can be rolled back. DuckDB only writes files.

[ADR-005](decisions/ADR-005-run-on-one-machine-not-a-cluster.md) explains what this means for Kloud Kart.

## Before / after

### The full rebuild

| Query / stage | Before | After | Change |
|---|---|---|---|
| **Whole job** | 1,401 s (1 run) | 805 s (median of 3) | **−43%** |
| Clean and write events | 967 s | 523 s | −46% |
| Reconcile counts | 207 s | 145 s | −30% |
| Data shuffled, whole job | 17.5 GiB | 8.9 GiB | −49% |
| Spilled to disk, whole job | 6.5 GiB | 2.6 GiB | −60% |
| Events table on disk | 1,914 MiB | 1,386 MiB | −28% |

The stage logs showed where the time went (`work/evidence/rebuild_stages.txt`). The events were shuffled by event id to remove copies, then shuffled again by month to be written. Resent copies always carry the same time, so one shuffle by ten-day slice does both jobs. Sorting each slice by time also made the files smaller.

The reconciliation code did not change. Its recount of the raw events, the same work on the same files, still fell from 158 to 114 s. The machine was therefore slower during the first rebuild, and part of the 43% is not due to tuning.

### One setting at a time, on the events step

| Setting | Runs | Time | Shuffled | Spilled | Change |
|---|---|---|---|---|---|
| Two shuffles, Spark's defaults | 1 | 790 s | 15.6 GiB | 4.1 GiB | Starting point |
| Two shuffles, 800 partitions instead of 200 | 1 | 783 s | 15.7 GiB | 12.4 GiB | −1% |
| Two shuffles, adaptive execution off | 1 | 843 s | 15.6 GiB | 4.1 GiB | +7% |
| **One shuffle by ten-day slice** | 2 | 491 and 511 s | 7.0 GiB | 0.2 GiB | **−37%** |
| One shuffle, adaptive execution off | 1 | 498 s | 7.0 GiB | 0.2 GiB | −37% |

- **Partitions:** more and smaller tasks did not help, because the same data still had to move twice.
- **Adaptive execution:** it helped the old method by merging 200 writing tasks, most of them empty, into 24. The new method sets its own 78 even tasks, so there is nothing left to merge. It stays on, because other steps use it.
- **Uneven tasks:** when writing, the slowest task takes 1.9 times the median. When reading, it takes 60 to 90 times the median, because old-platform files are large and new ones tiny. The large tasks run first and finish before the small ones do. [ADR-004](decisions/ADR-004-give-each-task-ten-days-of-events.md) explains the choice.

### File layout

| Layout of the same events | Files | Size, MiB | Write | 90-day question | MiB read | Two-year question | MiB read |
|---|---|---|---|---|---|---|---|
| **Chosen: by month, sorted by time, zstd** | 74 | 1,386 | 346 s | 2.2 s | 32 | 16 s | 223 |
| Tiny files, about 32 KiB each | 53,785 | 1,693 | 598 s | 19.8 s | 122 | 113 s | 558 |
| Not sorted by time | 74 | 1,381 | 402 s | 2.0 s | 78 | 17 s | 505 |
| Partitioned by day | 732 | 1,393 | 429 s | 2.8 s | 38 | 20 s | 268 |
| Snappy compression | 74 | 1,947 | 358 s | 1.7 s | 57 | 18 s | 404 |

Tiny files are what hurt: the same question takes nine times longer. Sorting did not make these questions faster, but it cut the data read by more than half. All eight layouts are in [ADR-003](decisions/ADR-003-store-events-by-month-in-three-sorted-files.md).

### Splitting events by category, after the first build

Adwoa's questions moved to the last 90 days by day and category. `work/jobs/evolve_tables.py` added category to the events' partitioning on the existing table and rewrote only July to October 2026: 10 of 74 files. Her questions on the curated table, median of three runs (`work/evidence/evolve_tables.txt`):

| Query / stage | Before | After | Change |
|---|---|---|---|
| One category, 90 days | 1.52 s, 36.3 MiB read | 0.68 s, 5.0 MiB read | **−55%** |
| All categories, 90 days, by day | 3.45 s, 35.8 MiB read | 2.83 s, 41.2 MiB read | −18% |
| One day, by category | 0.49 s, 4.2 MiB read | 0.37 s, 13.7 MiB read | −24% |

Day and category together, as worded in the request, could not be written: about 455 tiny files ran out of memory. Day alone made category questions slower. [ADR-006](decisions/ADR-006-add-the-reason-and-split-recent-events-by-category.md) has all four layouts.

Writing by category made the jobs slower, because each task kept five files open at once. Sorting each slice by category first lets it write one file at a time:

| Query / stage | Before | After | Change |
|---|---|---|---|
| Full rebuild, five files open | 1,045 s | 912 s, one file at a time | −13% |
| Writing the events in that rebuild | 495 s, 92 s of memory clean-up | 429 s, 60 s of memory clean-up | −13% |
| Temporary files written to disk in that rebuild | 2.6 GiB | 6.5 GiB | +150% |
| One month, December 2025, five files open | 178 and 183 s | 125, 148 and 169 s | −18%, comparing medians |

Against the layout before the change, the rebuild is 13% slower than the first day's 805 s, and the December month 32% slower than its 112 s. Both still meet their targets, but a month counted from command to exit took up to 183 s.

### Table maintenance

`work/jobs/maintain_tables.py` merges small files, removes table versions that neither the last three published runs nor the audit tags need, and deletes unused files more than a day old. Its first run on the curated tables took 71 s (`work/evidence/maintain_tables.txt`):

| Query / stage | Before | After | Change |
|---|---|---|---|
| All curated tables on disk | 8,376 MiB | 1,745 MiB | **−79%** |
| Events: versions, files on disk | 25 versions, 310 files, 7,760 MiB | 2 versions, 94 files, 1,603 MiB | −79% of disk |
| Order lines: versions, files on disk | 49 versions, 127 files, 529 MiB | 5 versions, 29 files, 120 MiB | −77% of disk |
| Run log, reconciliation, rejected rows: files read | 160 | 3 | −98% |
| Promotion table: files read for 74 rows | 63 | 1 | −98% |

- **Nothing readers see changed.** Every row of the six result tables gave the same fingerprint before and after, and the audit tags still give GHS 6,359,239,344.68 and GHS 6,358,891,762.17.
- **Unused files:** 32 old order line files that no remaining version used were deleted.
- **Not merged:** six small event files, each alone in its partition, such as October 2026, which holds one day. There is nothing to merge them with.
- **What it costs:** a rollback can now reach only the last three published runs. The runbook says so, and a test shows that an older run is refused rather than half-restored.
- **Running it again** found only the run log's three new entries to merge.

## Caveats

- Three runs are too few for a meaningful p95, so none is given.
- The runs after the change to category were made on another day. That morning, steps that the change did not touch were about 30% slower than before, so part of the slowdown may be the machine.
- The first rebuild was run once. The same old method took 967 s inside it and 790 s when repeated a day later, so timings on this machine vary. The events step improved by 37% when both methods were run on the same day, and that is the fairer figure.
- The same DuckDB clean-up at triple volume took from 14 to 27 minutes. The computer did not sleep or change power source during the slowest run, and I do not know why it was slower.
- The triple export repeats existing shoppers and products, and Finance's corrections were not tripled. Real growth would look different.
- No cluster was run, and neither was a larger single machine.
- Layout times were measured with files already in the computer's cache. They show processing, not disk speed.
- Spark reports almost no bytes read for these files. "MiB read" therefore comes from the operating system's count for the Spark process.
- The job counts the raw events a second time to check its own work. That takes about two minutes and was kept on purpose.
- Pandas: the limit is bracketed between 0.0275 and 0.03 rather than found exactly.
- Failed runs can use more memory after the last sample, so the container's limit is reported as their peak.
- The recorded peaks on the full history reach 2,104 MiB, slightly above the limit. The process figure probably includes shared library memory that the container does not count.
- Finishing does not mean the figures are right. The script still contains the errors described in [data_findings.md](data_findings.md).
