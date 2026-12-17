# Data findings — Kloud Kart

## Summary

The raw exports hold 107,923,388 shopper events and 5,310,290 order lines for 1 October 2024 to 30 September 2026. They load without errors, but 13 problems would distort or slow down the promotion results.

Adding up the orders exactly as exported gives GHS 450.9 million of revenue inside the promotion windows. The corrected figure is GHS 462.4 million. The totals differ by only 2.5%, but **43 of the 74 promotions are wrong**: Black Friday 2025 is GHS 18.6 million too high, while FS2601C is GHS 7.4 million too low. The errors pull in opposite directions, so the total looks believable.

Revenue here means quantity × unit price − discount, in the promotion's category, for orders that were not cancelled. The scripts are in `work/profiling/` and their saved outputs, named below, are in `work/evidence/`. Checksums taken before and after profiling match, so the exports are unchanged.

## Reconciliation

These counts come from the first full rebuild, and the pipeline repeats the checks on every run (`rebuild_first_run.txt`). Raw rows are counted from file headers, and removed copies are counted from the raw data, so neither depends on the cleaning code.

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Events, raw: old platform | 35,338,244 | | |
| Events, raw: new platform | 72,585,144 | | |
| Events, raw: total | 107,923,388 | | |
| Resent events | | −429,495 | Exact copies, same event id (F-07) |
| **Events, in curated table** | **107,493,893** | | |
| Order lines, raw | 5,310,290 | | |
| Repeated November 2025 lines | | −220,811 | Older copy dropped, newer copy kept (F-02) |
| **Order lines, in curated table** | **5,089,479** | | |
| Corrections, raw | 1,891 | | |
| Repeated corrections | | −2 | Exact copies (F-06) |
| Corrections with no matching order | | −5 | Rejected and reported (F-06) |
| **Corrections applied** | **1,884** | | |

As an independent check, the 5,109,890 purchase events become 5,089,479 once copies are removed. That equals the number of order lines exactly. All 2,894,210 orders have a purchase event, and no purchase event lacks an order.

## Findings, ranked by risk

### F-01: App orders are recorded one hour late — Severity: High

- **What it is:** Every app order placed from 1 March 2025 to 30 April 2026 carries an order time one hour ahead.
- **How I detected it:** Web and WhatsApp orders with a promo code always fall inside that promotion's window, but 39,189 of 146,539 app lines do not. Matching each order to its purchase event showed a gap of exactly one hour (`profile_orders.txt`, `profile_events.txt`).
- **Scale:** 724,621 orders.
- **Effect on the client's number:** Promotion revenue is GHS 52.4 million too low across 43 promotions. The worst, FS2602A, loses 35.8%. Sales would look weaker than they were.
- **What I did about it:** Rule: subtract one hour from app orders recorded from 01:00 on 1 March 2025, in exports up to 2 May 2026. With the rule applied, no order is left with a gap (`verify_findings.txt`).
- **Residual risk:** The cause is unknown, so the fault could return. The pipeline compares order and purchase times on every run, and stops if any order is more than two minutes from its purchase.

### F-02: November 2025 orders are exported twice — Severity: High

- **What it is:** The export dated 5 January 2026 repeats every November 2025 order line.
- **How I detected it:** There are 16 exports where 15 were expected. Grouping by order and line number found each November line twice (`profile_orders.txt`).
- **Scale:** 220,811 lines. Only the status differs, on 31,012 lines that were pending in the first copy.
- **Effect on the client's number:** Promotion revenue is GHS 44.7 million too high across 4 promotions. Black Friday 2025 rises by 103.7%.
- **What I did about it:** Rule: keep the copy exported last, because it holds the final status.
- **Residual risk:** Low. Any later repeat is handled by the same rule.

### F-03: The new platform renamed its events — Severity: High

- **What it is:** `page_view` became `view`, and `cart_add` became `add_to_cart`, when the platform changed in July 2025.
- **How I detected it:** Counting event types by platform (`profile_events.txt`).
- **Scale:** 61,768,718 events use the new names.
- **Effect on the client's number:** The analyst's script looks only for the old names. It misses 65% of promotion views (1,924,257 of 5,548,101 counted) and reports no views or cart adds for 43 promotions.
- **What I did about it:** Rule: translate both sets of names into one, and stop the run if an unknown name appears.
- **Residual risk:** Low, because unknown names stop the run.

### F-04: Recent orders in each export never get a final status — Severity: Medium

- **What it is:** Orders placed up to six days before an export are often still pending, and the exports never update them. November 2025 is the only exception, because it was exported again.
- **How I detected it:** Comparing status with the days between order and export (`profile_orders.txt`).
- **Scale:** 554,092 lines, excluding those settled by the second November export.
- **Effect on the client's number:** GHS 67.6 million of promotion revenue, in 12 promotions, comes from pending orders. Leaving them out would cut FS2603C by 81.7%.
- **What I did about it:** Rule: keep them and show the pending share. Of the 31,012 November lines that settled, 90.7% were delivered, 5.6% cancelled and 3.7% returned.
- **Residual risk:** Some of these orders were probably cancelled, so revenue is slightly overstated for those 12 promotions.

### F-05: One promotion's app discounts were not recorded — Severity: Medium

- **What it is:** App orders in promotion FS2603A, on 17 March 2026, show a discount of zero.
- **How I detected it:** Matching Finance's correction list to the order lines (`profile_orders.txt`).
- **Scale:** 1,884 lines and GHS 347,582.51 of missing discounts.
- **Effect on the client's number:** FS2603A's revenue is 14.1% too high, or GHS 337,039.56 once cancelled orders are excluded.
- **What I did about it:** Rule: apply Finance's amounts to the matching lines, keeping the earlier figures for audit.
- **Residual risk:** Any discount missing from Finance's list would go unnoticed.

### F-06: Finance's list contains rows that cannot be applied as they are — Severity: Medium

- **What it is:** Two corrections are listed twice, and five refer to orders that do not exist.
- **How I detected it:** Grouping by order and line number, then matching to orders (`profile_orders.txt`).
- **Scale:** 7 of 1,891 rows. The five unmatched rows total GHS 1,136.00 and are marked "customer complaint refund".
- **Effect on the client's number:** None on revenue if handled. Repeated rows would make the correction step fail or apply twice.
- **What I did about it:** Rule: use each repeated row once, and reject and report the five.
- **Residual risk:** Finance must confirm what the five rows refer to.

### F-07: Three days of events were sent twice — Severity: Medium

- **What it is:** Events from 10 to 12 February 2026 arrived again on 16 February.
- **How I detected it:** Counting repeated event ids. Every copy is identical to its original (`profile_events.txt`).
- **Scale:** 429,495 events.
- **Effect on the client's number:** No promotion falls on those days, so the windows are unaffected. The comparison days are not: views on 12 February show as 217,805 instead of 108,981. That is exactly one week before FS2602A, whose lift would look smaller.
- **What I did about it:** Rule: keep one copy of each event id.
- **Residual risk:** Low.

### F-08: Two days are almost empty — Severity: Medium

- **What it is:** 12 and 13 July 2025, just before the new platform's first full day, have no orders and almost no events.
- **How I detected it:** Counting events and orders by day (`verify_findings.txt`).
- **Scale:** 258 and 87 events. The quietest normal day has 75,314.
- **Effect on the client's number:** As comparison days they would make a promotion look far better than it was. 12 July is exactly one week after FS2507A.
- **What I did about it:** Rule: never use these days for comparison.
- **Residual risk:** The missing activity cannot be recovered from these exports.

### F-09: Events can arrive in a later folder than their own date — Severity: Medium

- **What it is:** Folders show when an event arrived, not when it happened.
- **How I detected it:** Comparing folder dates with event times (`profile_events.txt`).
- **Scale:** 158,061 old-platform events sit in the following month's folder. New-platform events arrive up to four days late, apart from the resent ones.
- **Effect on the client's number:** Reprocessing a month from its own folders alone would lose events from its last days.
- **What I did about it:** Rule: file events by when they happened, and read the folders that follow when reprocessing a month.
- **Residual risk:** An event arriving later than any seen so far would be missed until the next full rebuild.

### F-10: The two platforms record prices in different units — Severity: Medium

- **What it is:** The old platform uses cedis (`price_ghs`). The new one uses pesewas (`price_pesewas`), 100 to the cedi.
- **How I detected it:** The column layouts differ (`inventory_history.txt`). After dividing by 100, the median event price equals the catalogue price on both platforms (`profile_events.txt`).
- **Scale:** All 72,585,144 new-platform events, apart from searches, which have no price.
- **Effect on the client's number:** None on the requested measures, because revenue comes from orders. Any analysis of event prices would be 100 times too high.
- **What I did about it:** Rule: store every price in cedis as an exact decimal.
- **Residual risk:** Low.

### F-11: Anonymous shoppers are recorded in two ways — Severity: Low

- **What it is:** They have no customer id on the old platform, and customer `0` on the new one.
- **How I detected it:** Customer `0` was the most frequent id. Anonymous events are 31.3% of the total on both platforms, which supports the two meaning the same thing (`profile_events.txt`).
- **Scale:** 11,048,623 blank and 22,725,749 zero.
- **Effect on the client's number:** None on the requested measures. Counts per customer would show one impossibly active shopper.
- **What I did about it:** Rule: turn `0` into a missing value.
- **Residual risk:** Low.

### F-12: Customer ids change format in the orders — Severity: Low

- **What it is:** Ids are numbers up to the July 2025 export, and text such as `C0001234` from August 2025.
- **How I detected it:** Comparing column layouts and id patterns (`inventory_history.txt`, `profile_orders.txt`).
- **Scale:** 1,594,772 lines use numbers and 3,715,518 use text.
- **Effect on the client's number:** None on the requested measures. A customer active in both periods would be counted as two people.
- **What I did about it:** Rule: store every id as a number.
- **Residual risk:** Low.

### F-13: The new platform writes thousands of tiny files — Severity: Low

- **What it is:** Its events are spread over 9,199 files with a median size of 33 KiB. The old platform used 30 files, with a median of about 30 MiB.
- **How I detected it:** File inventory (`inventory_history.txt`).
- **Scale:** 9,199 of the 9,255 Parquet files.
- **Effect on the client's number:** None on the figures. It threatens the rebuild time target, which will be measured in `runtime_report.md`.
- **What I did about it:** Rule: write the curated tables as fewer, larger files.
- **Residual risk:** The raw files still have to be read once for every full rebuild.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Customer 100001 buys up to 200 units per line | Everyone else buys at most 17, and this customer makes up 35% of promotion revenue | It behaves like a wholesale buyer: active on 728 days, across 1,181 products, with a normal cancellation rate (5.6% against 5.3%). The rows stay, and results will be shown with and without this customer |
| 11,637 order lines cost nothing | A price of zero suggests lost data | Every one is a single item marked `FREEGIFT`, and no other line has a zero price |
| 583 events fall outside the two years | They are dated 30 September 2024 and 1 October 2026 | They lie within 41 minutes before the start and 26 minutes after the end, which fits visits that cross midnight |
| 6,751,325 events have no product | Product is needed to assign a category | All of them are searches, which are not about one product |
| Event times are in UTC, promotion times are local | A time zone mismatch could move sales out of their windows | Ghana is on UTC all year, and every web and WhatsApp promo order falls inside its window |
| One product has 14,550,215 events | It is 13% of all events | It is a popular product with normal events. It matters for spreading the work evenly, not for correctness |
| `FREEGIFT` is not in the promotion calendar | Every other promo code is | It marks a gift line rather than a promotion |

## Could not verify

- **Whether a promotion made a profit.** The exports contain no product costs, so only revenue can be compared.
- **How the 554,092 pending lines ended.** November's outcomes suggest most were delivered, but other months may differ.
- **Who customer 100001 is.** Wholesale is my reading of the buying pattern. The business should confirm it.
- **Whether returned orders should count as revenue.** They are included for now and are worth GHS 14.7 million inside the promotion windows. Finance should decide.
- **Why 12 and 13 July 2025 are empty.** The timing suggests the platform move, but nothing in the exports says whether trading stopped or the records were lost.
- **What Finance's five unmatched corrections refer to.**
