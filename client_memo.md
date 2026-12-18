# Memo to Nana

**From:** Enoch Kumi Asamoah
**Date:** 18 December 2026
**Subject:** What two years of promotions did, and whether you need a cluster

## What I found

- **Every promotion sold more than an ordinary day.** Compared with the same hours on nearby weeks, the 72 flash sales brought in GHS 265.8 million more from retail customers, GHS 203.0 million of it in Appliances. The two Black Fridays brought in GHS 12.7 million more. Shoppers did not simply move purchases into the sale: nearby days sold slightly more than usual, not less.
- **Whether a sale paid depends on your margin.** A flash sale covered its discount only where the category's margin was at least 85% to 100% of the discount. 40% off needed a margin of 34% to 39%, and Black Friday's 20% off needed 27% to 29%. Marketing and Finance can both be right, for different categories.
- **The exported figures were wrong for 43 of the 74 promotions.** App orders were recorded an hour late, and November 2025 orders were sent twice. The total was only 2.5% off, but single sales were up to GHS 18.6 million wrong.
- **Finance's corrections fix one sale, FS2603A.** Its app discounts were never recorded, so its revenue was GHS 337,039.56, or 14.1%, too high. All 1,884 corrected lines belong to it. Five corrections match no order and were set aside. Both the before and after figures are kept, and each corrected line says why it changed.
- **You do not need a cluster, now or at three times today's volume.** One ordinary computer did all the work, and so did one with laptop-sized memory. A free tool built for a single computer cleaned the full history in about 4 minutes. At three times the volume, today's setup would take about 34 minutes against your 20.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| A clean history of every shopper event and order line | Done: 107.5 million events and 5.1 million order lines, every removed row explained | `data_findings.md` |
| Each promotion compared with ordinary days | Done, for all 74 | `decisions/ADR-002-compare-promotions-with-the-same-hours-on-nearby-weeks.md` |
| Finance's corrections, with before and after figures | Done | `decisions/ADR-001-keep-newest-copy-and-merge-corrections.md` |
| Full refresh under 20 minutes, one month under 3 | Met: 15 minutes, and 169 seconds at worst | `runtime_report.md` |
| A straight answer on a cluster | Not needed | `decisions/ADR-005-run-on-one-machine-not-a-cluster.md` |
| Adwoa's 90 days by category, and a reason on each corrected line | Done, without rewriting old data | `decisions/ADR-006-add-the-reason-and-split-recent-events-by-category.md` |
| Extra: the margin each sale needed to break even | Done | `improvement.md` |

## What I recommend

1. **Set the budget by margin, not by revenue.** Fund a sale only where its category's margin beats its break-even figure. Discounts of 40% need margins near 40%.
2. **Do not rent a cluster.** When a full refresh passes 15 minutes or a month passes 160 seconds, move to one faster computer first.
3. **Ask Finance to decide three things:** whether returned orders count as revenue, what the five unmatched corrections refer to, and whether customer 100001 is a wholesale buyer.

## What I could not stand behind

- **Profit.** The data has no product costs, so the break-even figures need your own margins.
- **GHS 67.6 million of promotion revenue from orders still pending.** How they ended is not in the data.
- **GHS 14.7 million from returned orders,** counted as sales until Finance decides.
- **Customer 100001 as wholesale.** I inferred this from the buying pattern.
- **12 and 13 July 2025,** which are almost empty, with no record of why.
- **The forecast for three times the volume.** It copies today's shoppers, and the same job varied from 14 to 27 minutes between runs.
