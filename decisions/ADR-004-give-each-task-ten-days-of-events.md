# ADR-004: Give each task ten days of events instead of letting Spark divide the work

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Enoch Kumi Asamoah

## Context

Cleaning and writing 107.9 million events is the longest part of the rebuild. The work is uneven in three places:

- **Source files.** The old platform wrote 30 files of up to 1.8 million events. The new one wrote 9,199 files, with a median size of 32 KiB. Some reading tasks get over 5 million events and most get very few.
- **Months.** December 2025 has 6.8 million events and October 2024 has 3.2 million.
- **Customers.** Customer 100001 has 11,215 orders, and anonymous shoppers share one empty customer id.

The first version moved the events between tasks twice: by event id to remove copies, then by month to write them. Two large shuffles took most of the 23 minutes.

## Decision

We divide the events into slices of about ten days, three to a month, and give each task one slice. The task removes the copies in its slice, sorts it by time and writes it as one file, so the events are shuffled once. Nothing in the rebuild groups by customer.

## Alternatives considered

### Alternative A: Leave it to adaptive query execution

- **How it would work:** Keep both shuffles and let Spark merge small tasks and split large ones as it runs.
- **Why it is attractive:** It is on by default and needs no code.
- **Why rejected:** It balances tasks but cannot remove a shuffle. With it, the old method took 790 seconds, and without it 843. The new method takes 491 to 511 seconds either way.

### Alternative B: Use more, smaller tasks

- **How it would work:** Raise the shuffle from 200 to 800 partitions.
- **Why it is attractive:** It is one setting, and the usual advice for uneven work.
- **Why rejected:** It took 783 seconds against 790, and wrote 12.4 GiB of temporary files to disk instead of 4.1 GiB.

### Alternative C: One task per month

- **How it would work:** The same single shuffle, with a whole month in each task.
- **Why it is attractive:** It gives one larger file for each month.
- **Why rejected:** Four tasks share 4 GB of memory. A whole December would be three times the largest slice, and that slice already had to use the disk a little. This was judged from the slice sizes, not run.

## Consequences

- **What this buys:** This step fell from 790 to a median of 498 seconds. Data shuffled fell from 15.6 to 7.0 GiB, and temporary disk use from 4.1 GiB to 157 MiB. The slowest writing task takes 1.9 times as long as the median one.
- **What this costs:** The number of slices is fixed in the code for a history that touches 26 months. A longer history still works, but tasks then take more than one slice each. Reading is still uneven, with the slowest task at 25 seconds against a median of 0.4. Those large tasks start first and finish while the small ones are still running, so they do not hold up the stage.
- **What it costs the client if I am wrong:** If traffic piled into a single ten-day period, one task would run long after the others had finished. The rebuild would be slower, not incorrect.
- **What would make me revisit this:** A slice above about 5 million events, twice the largest today, or a step that has to group by customer.

## What this survives

- **An event sent twice.** Both copies have the same time, so they land in the same slice and one is removed.
- **A repeated event whose time was changed.** The copies could land in different slices and both survive. The reconciliation then finds one event too many and stops the run before anything is published. A test covers this.
- **A sale day.** 28 November 2025, the busiest day, has 381,656 events, about a fifth of its slice, so it needs no special handling.

Evidence: `work/evidence/tune_events.txt` and `work/evidence/rebuild_stages.txt`.
