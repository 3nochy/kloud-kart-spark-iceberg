# ADR-001: Keep the newest copy of each row and merge Finance's corrections before publishing

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Enoch Kumi Asamoah

## Context

The exports repeat some rows. All 220,811 order lines of November 2025 were exported a second time, with 31,012 of them now settled from pending to a final status. Another 429,495 events were sent twice, as exact copies. Finance also supplied 1,891 discount corrections, of which two are repeats and five match no order.

An auditor must be able to see the figures before and after the corrections. Nobody should ever read a table that is half corrected.

## Decision

We keep one row per order line, the copy exported last, and one row per event id. We then merge Finance's corrections into a hidden draft of the order lines, publish it only once every count reconciles, and tag the versions before and after the merge.

## Alternatives considered

### Alternative A: Apply the corrections while cleaning

- **How it would work:** Join Finance's list to the raw order lines and write only the corrected discounts.
- **Why it is attractive:** It needs one write instead of two.
- **Why rejected:** The uncorrected figures would never exist in the table, so there would be nothing to show an auditor.

### Alternative B: Remove only rows that are identical

- **How it would work:** Drop exact copies and keep everything else.
- **Why it is attractive:** It needs no rule about which copy to trust.
- **Why rejected:** The 31,012 lines whose status changed are not identical, so they would still be counted twice.

### Alternative C: Keep every copy and filter in each query

- **How it would work:** Load all rows and let each query pick the newest.
- **Why it is attractive:** Nothing is lost, and loading is simpler.
- **Why rejected:** One forgotten filter doubles Black Friday 2025. The history is meant to be cleaned once.

## Consequences

- **What this buys:** Promotion revenue reads GHS 462,752,441.34 before the corrections and GHS 462,415,401.78 after them, from the same table. Running the rebuild twice gives the same result.
- **What this costs:** The first status of the November orders is not in the curated table, only in the raw exports. The tagged versions keep their data files from being cleaned up.
- **What it costs the client if I am wrong:** If an older copy were the correct one, settled orders would show the wrong status. If Finance's amounts were wrong, FS2603A's revenue would be understated by up to GHS 337,039.56.
- **What would make me revisit this:** A second export that is less complete than the first, or corrections that state a change in discount instead of the correct amount.

## What this survives

- **The same list applied twice.** Each correction states the final discount, so nothing is deducted twice.
- **Two different amounts for one line.** The merge fails and nothing is published.
- **A correction for an order that does not exist.** It goes to `rejected_rows` with the reason, and the rest are applied.
- **A job stopped part-way.** Readers stay on the last published version, because the draft is hidden from them.
