# ADR-002: Compare each promotion with the same hours on the weeks around it

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Enoch Kumi Asamoah

## Context

Nana wants to see what each of the 74 promotions brought in, next to the same window on comparable ordinary days. The brief does not say what makes a day comparable, or which orders count as revenue. Both choices change the answer.

- Orders vary by hour, weekday and season, and most promotions last two hours.
- 12 and 13 July 2025 are almost empty (F-08), and other promotions run on some nearby days.
- Customer 100001 buys in wholesale quantities and makes up 35% of promotion revenue.
- GHS 67,577,814.99 of promotion revenue comes from orders that are still pending (F-04).

## Decision

We compare each promotion with the same weekday and hours in the four weeks before and after it, and take the median of those windows as the ordinary day.

- We leave out windows that overlap any promotion, fall on 12 or 13 July 2025, or lie outside the history.
- A promotion on one category is compared with that category only.
- Revenue is net of discount. It includes pending and returned orders and leaves out cancelled ones. Pending revenue has its own column.
- Orders and revenue are shown twice: for everyone, and without customer 100001.

## Alternatives considered

### Alternative A: Compare with the hours just before and after the promotion

- **How it would work:** Use the same day, a few hours earlier or later.
- **Why it is attractive:** Season and weekday are identical.
- **Why rejected:** A sale at 20:00 would be compared with quieter or busier hours, and Black Friday fills the whole day, so it has no such hours.

### Alternative B: Use the average instead of the median

- **How it would work:** Add up the ordinary windows and divide by their number.
- **Why it is attractive:** It is the more familiar figure.
- **Why rejected:** One large wholesale order can move an average of eight windows. For retail flash sales the choice hardly matters: the total lift is GHS 265.7 million with the average and GHS 265.8 million with the median.

### Alternative C: Use two or six weeks on each side

- **How it would work:** The same rule with a narrower or wider range.
- **Why it is attractive:** Two weeks stays closer in season. Six gives more days to compare.
- **Why rejected:** Flash sale lift stays between GHS 265.7 and 265.9 million either way. Two weeks leaves at most four windows, so one odd day weighs more, and six reaches further into other seasons.

## Consequences

- **What this buys:** Every promotion has between three and eight comparison windows, and the table lists their dates so anyone can check them. Without customer 100001, all 74 promotions sold more than an ordinary day: GHS 265.8 million more across the 72 flash sales and GHS 12.7 million more across the two Black Fridays.
- **What this costs:** The lift is extra revenue, not profit. The exports hold no product costs, so the table cannot say whether GHS 108,089,108.84 of discounts paid for itself.
- **What it costs the client if I am wrong:** Black Friday is the weak spot. Its comparison weeks run into the Christmas season, and its lift moves between GHS 10.2 and 14.6 million with the rule used. The flash sale result does not depend on the rule.
- **What would make me revisit this:** Product costs becoming available, the business saying that customer 100001 is an ordinary shopper, or promotions running so often that few ordinary weeks remain.

## What this survives

- **Shoppers only moving their purchases into the sale.** Orders in the same category, outside the sale's hours, were 0.9% to 3.3% above normal on each of the three days before, the day itself and the three days after. A shift would show as a fall. Purchases moved from other categories or from further away were not tested.
- **One very large order.** On an ordinary day the median absorbs it. During a promotion it still counts, which is why results are also shown without customer 100001.
- **An ordinary window with no sales.** It counts as zero instead of disappearing, so it cannot flatter the ordinary day.
- **A promotion with no comparable day left.** The job stops and the last published table stays in place.

Evidence: `work/evidence/build_promotions.txt` and `work/evidence/challenge_lift.txt`.
