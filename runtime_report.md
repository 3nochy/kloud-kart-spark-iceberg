# Runtime report

## Target

- Rebuild the full curated history in under 20 minutes.
- Reprocess one month in under 3 minutes without touching the others.
- Find where the analyst's current script stops working on her 2 GB laptop.

## Method

- **Container:** the lab's `pandas` service, fixed at 2 CPUs and 2 GB of memory with no swap.
- **What was timed:** the analyst's script, unchanged, from container start to exit. A failed run is timed until it was killed.
- **Data:** exports generated for the same cohort at different scales. Scale 0.02 covers the same two years and promotions as the full history, with about 2% of the traffic.
- **Runs:** three at the two scales either side of the limit and on the full history, one at the others. File caches were not cleared between runs. The table reports the median and the worst.
- **Peak memory:** the operating system's highest recorded use for the process, sampled about five times a second.
- **How to reproduce:** `work/benchmarks/pandas_baseline.sh 0.0275 3`. Every run is recorded in `work/evidence/pandas_baseline.csv`.

## Results

### Rebuilding the full history

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| First full rebuild, Spark's default settings | 1 | 23 min 21 s | – | 23 min 21 s | **No**, the target is 20 min |

Cleaning and writing the events took 16 min 7 s of this, and reconciling the counts 3 min 27 s (`work/evidence/rebuild_first_run.txt`). The run took place in the `spark` service, fixed at 4 CPUs and 6 GB of memory. The time is the job's own, from its first log entry to publishing.

### Reprocessing one month

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| March 2026, has Finance's corrections | 3 | 142 s | – | 149 s | Yes, the target is 180 s |
| August 2025, about 96 small files a day | 3 | 164 s | – | 172 s | Yes |
| December 2025, the most order lines | 3 | 156 s | – | 156 s | Yes |

These are the job's own times, from its first log entry to publishing. Starting and stopping Spark adds 10 to 15 seconds. Counted from command to exit, August's worst run took 187 s and missed the target, so the margin is thin.

After these runs, every column of every row in the three months was identical to what the full rebuild had produced, and the rows of all other months were unchanged in number (`work/evidence/reprocess_month.txt`).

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

## Caveats

- Three runs are too few for a meaningful p95, so none is given.
- The limit is bracketed between 0.0275 and 0.03 rather than found exactly.
- Failed runs can use more memory after the last sample, so the container's limit is reported as their peak.
- The recorded peaks on the full history reach 2,104 MiB, slightly above the limit. The process figure probably includes shared library memory that the container does not count.
- Finishing does not mean the figures are right. The script still contains the errors described in [data_findings.md](data_findings.md).
