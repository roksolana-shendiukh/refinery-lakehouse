# Analytics dashboard

One dashboard answers seven business questions for two groups of analysts. Market analysts see the whole U.S.; regional analysts see their own region next to the U.S. average.

## Pages

| Page | Questions |
|---|---|
| **Market** | Q1–Q5: weekly U.S. supply, seasonality, recovery to 2019, product mix, prices and spending |
| **Regional** | Q6–Q7: regional retail prices against the U.S., and tanker arrivals per week |

A separate Global Filters page holds `Period`, `Product`, `Region` and `Fuel`.

## Questions

| # | Question | Source |
|---|---|---|
| Q1 | How much of each product did the U.S. consume this week? | `fact_periodic_supply_weekly` |
| Q2 | How seasonal is demand for each product? | `fact_periodic_supply_weekly` |
| Q3 | Has demand recovered to the 2019 level? And how is the product mix shifting? | `fact_periodic_supply_weekly` |
| Q4 | How did retail prices move, and how volatile are they? | `fact_periodic_price_weekly` |
| Q5 | What is the estimated weekly U.S. spend on gasoline and diesel? | `fact_periodic_price_weekly` |
| Q6 | How do regional retail prices compare to the U.S. average, and how far is each region from it this week? | `fact_periodic_price_weekly` |
| Q7 | How many tankers arrived at each region's ports every week? | `fact_accumulating_port_call` |

The row filter and the price mask from [gold.md](gold.md) apply to every query, so the same question shows each viewer only what their group may see.

## How it is deployed

- The layout is in `dashboards/refinery_analytics.lvdash.json`, and the bundle resource is in `resources/refinery_analytics.dashboard.yml`.
- `embed_credentials: false`: every viewer runs the queries with their own rights, so ABAC applies to each person and not to the dashboard owner.
- The warehouse and the catalog and schema come from bundle variables, so the same file runs in DEV and PROD.
- Access: `CAN_RUN` for the two analyst groups.

## Known limitations

- **Weeks without tanker data.** Q7 has gaps wherever the AIS producer did not run.
- **Freshness.** The dashboard shows whatever is in gold. If the Thursday job fails, the latest week stays the previous one, and nothing on the page marks it as stale.
- **Question numbering.** Check the question numbers against the analytical questions document before the demo.