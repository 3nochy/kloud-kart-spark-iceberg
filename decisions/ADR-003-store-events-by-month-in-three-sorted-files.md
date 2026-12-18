# ADR-003: Store the events by month, in three files sorted by time, with zstd

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Enoch Kumi Asamoah

## Context

The curated history holds 107.5 million events and 5.1 million order lines. Three kinds of use matter:

- Adwoa asks about single promotions, the last 90 days and the full two years.
- One month must be replaceable without touching the others.
- The live pipeline that comes next will read these tables and add to them.

The raw events arrive in 9,229 files, most of them around 32 KiB.

## Decision

We partition events and order lines by month. The events of each month are written as three files of about 19 MiB, each covering about ten days and sorted by time, and compressed with zstd. Order lines get about one file of 4 MB a month.

## Alternatives considered

Each layout was written from the same events and asked the same three questions. Times are the median of three runs. "Read" is what Spark asked the disk for.

| Layout | Files | Size, MiB | Write, s | One sale: s / MiB read | 90 days: s / MiB read | Two years: s / MiB read |
|---|---|---|---|---|---|---|
| **Chosen: by month, sorted, zstd** | 74 | 1,386 | 346 | 0.35 / 4.1 | 2.2 / 32 | 16 / 223 |
| By month, not sorted by time | 74 | 1,381 | 402 | 0.23 / 9.2 | 2.0 / 78 | 17 / 505 |
| By month, tiny files | 53,785 | 1,693 | 598 | 0.57 / 3.2 | 19.8 / 122 | 113 / 558 |
| By day | 732 | 1,393 | 429 | 0.29 / 1.1 | 2.8 / 38 | 20 / 268 |
| No partitions, sorted | 74 | 1,386 | 374 | 0.40 / 4.1 | 2.2 / 32 | 18 / 223 |
| Chosen layout, snappy | 74 | 1,947 | 358 | 0.38 / 7.0 | 1.7 / 57 | 18 / 404 |
| Chosen layout, gzip | 74 | 1,362 | 385 | 0.34 / 4.5 | 1.9 / 35 | 18 / 245 |
| Chosen layout, uncompressed | 74 | 3,373 | 362 | 0.21 / 12.4 | 1.9 / 112 | 15 / 742 |

### Alternative A: Partition by day

- **How it would work:** One folder for each of the 732 days.
- **Why it is attractive:** A question about one sale reads 1.1 MiB instead of 4.1.
- **Why rejected:** It makes ten times as many files, takes 24% longer to write, and is a little slower on the 90-day and two-year questions. Saving 0.06 seconds on a sale is not worth that.

### Alternative B: No partitions

- **How it would work:** The same sorted files in one folder.
- **Why it is attractive:** Queries read exactly as much, because the files are sorted by time and Iceberg skips those outside the dates asked for.
- **Why rejected:** Partitions are what let one month be replaced cleanly. Here they serve the one-month job more than they serve queries.

### Alternative C: Snappy, or no compression

- **How it would work:** The same files with a lighter codec.
- **Why it is attractive:** Lighter codecs are cheaper to unpack. The 90-day question took 1.7 to 1.9 seconds instead of 2.2.
- **Why rejected:** The files are 40% larger with snappy and 143% larger uncompressed, to save at most half a second. Gzip is 2% smaller but 11% slower to write.

## Consequences

- **What this buys:** Adwoa's 90-day question takes 2.2 seconds. Stored in tiny files like the ones the platform sends, it takes 19.8.
- **What this costs:** The files are much smaller than the 128 MiB or more usually advised. At this size that costs nothing we could measure, but a table many times larger would want bigger files.
- **What it costs the client if I am wrong:** Little. A layout can be changed on the existing table for new data, without rewriting the history. The cost would be slower questions until then.
- **What would make me revisit this:** Most questions becoming about recent days and one category, or the live pipeline adding small files every few minutes. The first happened: [ADR-006](ADR-006-add-the-reason-and-split-recent-events-by-category.md) adds category to the events' partitioning.

## What this survives

- **Replacing one month.** The month's files are swapped in one commit, and the files of the other months are not touched.
- **Small files arriving from a live feed.** They slow questions down, as the test shows, but a maintenance job can merge them without changing any figures.
- **A question that forgets the date.** It reads every file, which takes about 16 seconds instead of failing.

Files were already in the computer's memory cache, so the times show processing rather than disk speed. On a slower disk, the layouts that read less would gain more. Evidence: `work/evidence/file_layouts.txt`.
