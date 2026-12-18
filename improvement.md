# Improvement beyond the brief: the break-even margin of every promotion

## The problem it solves

Marketing says flash sales pay for themselves. Finance says the discounts cost more than they bring in. Nana has to set next quarter's promotion budget between them.

The promotion table shows how much extra each sale sold, but extra sales are not profit, and the exports hold no product costs. So the data alone cannot say who is right, and the table on its own leaves the argument where it was.

## What I built

A `break_even_margin_pct` column in the promotion table, `promotion_performance`: the lowest profit margin at which the sale's extra sales paid for its extra discount.

- **How it is worked out.** Orders are sold at list price, and discounts appear only on lines with a promo code. With margin *m* on the list price, a sale's extra profit is *m* × its extra sales before discount, less its extra discount. It breaks even when *m* = extra discount ÷ extra sales before discount. "Extra" means compared with the typical ordinary day, by the same rules as every other column ([ADR-002](decisions/ADR-002-compare-promotions-with-the-same-hours-on-nearby-weeks.md)).
- **Retail customers only.** The wholesale customer is left out, as in the headline figures.
- **Empty when the sale sold no more than an ordinary day.** No margin is then high enough.
- **Where it runs.** `work/jobs/build_promotions.py`, with the rest of the table, so it is refreshed after every rebuild or month run. Four supporting columns show the extra discount itself. Three tests in `work/tests/test_promotions.py` cover the arithmetic, a sale that sold less than usual, and wholesale.

To list the sales that lost money at a given margin, Adwoa can run, for example at 25%:

```sql
SELECT promo_code, category, discount_pct, break_even_margin_pct
FROM lake.curated.promotion_performance
WHERE break_even_margin_pct > 25 OR break_even_margin_pct IS NULL
ORDER BY break_even_margin_pct DESC
```

## What it is worth to Nana

It turns the argument into one comparison she can make with a figure only she has: her margin in each category.

| Discount | Sales | Break-even margin |
|---|---|---|
| 10% | 11 | 8.6% to 10.1% |
| 15% | 13 | 12.7% to 14.8% |
| 20% | 13 | 17.1% to 20.0% |
| 25% | 13 | 22.0% to 23.2% |
| 30% | 9 | 25.7% to 27.5% |
| 40% | 13 | 34.1% to 39.2% |
| Black Friday, 20%, every category | 2 | 26.6% and 29.4% |

- **A flash sale paid for itself only where the margin was at least 85% to 100% of the discount.** If Groceries earn 15%, the 15 grocery sales at 20% off or more lost money, however many shoppers came. If Phones earn 40%, every phone sale paid. Both camps can be right, for different categories.
- **Black Friday needed more than its discount.** It ran for a whole day across every category, so the 20% also went to shoppers who would have bought anyway. It paid only above 26.6% and 29.4% margin.
- **Deeper discounts did not bring enough extra volume to change this.** The break-even margin rises almost exactly with the discount (correlation 0.98).
- **The live pipeline in Module 5B** can score each new promotion the day it ends.

What it does not include: delivery and payment costs, and purchases moved from other categories. Returned orders still count as sales, as everywhere in the table. Shoppers moving purchases into the sale from nearby days in the same category were checked and not found ([ADR-002](decisions/ADR-002-compare-promotions-with-the-same-hours-on-nearby-weeks.md)). Black Friday covers every category, so it needs her blended margin.

## What it cost

- 54 lines of code and tests, and five new columns on the existing table, added the same way as Finance's reason ([ADR-006](decisions/ADR-006-add-the-reason-and-split-recent-events-by-category.md)).
- The promotion table took 108 s to build, against 105 s before.
- Nothing new to maintain: it is refreshed with the rest of the table.

Evidence: `work/evidence/break_even.txt`.
