# Gold layer

Gold is a star schema for analysis: three facts that share conformed dimensions. Analysts and the dashboard query only gold.

## Facts

| Fact | Type | Grain | Source |
|---|---|---|---|
| `fact_periodic_supply_weekly` | periodic snapshot | product × area × week | `eia_supply` (silver) |
| `fact_periodic_price_weekly` | periodic snapshot | grade × market (area or hub) × week | `eia_price` (silver) |
| `fact_accumulating_port_call` | accumulating snapshot | one tanker visit to a terminal zone, from arrival to mooring to departure | AIS silver tables (PROD only) |

Facts are periodic when they measure a state every week, and accumulating when one row follows a process from start to end and gets updated as the process moves on.

## Dimensions

Nine dimensions: `dim_date`, `dim_time`, `dim_area`, `dim_hub`, `dim_product`, `dim_fuel_grade`, `dim_status`, `dim_port`, `dim_vessel`.

| Dimension | Type | Notes |
|---|---|---|
| `dim_date`, `dim_time` | generated | Calendar and time of day. `date_sk` is `yyyyMMdd`, `time_sk` is `hhmm`, so keys are readable |
| `dim_area`, `dim_hub`, `dim_product`, `dim_fuel_grade`, `dim_port` | SCD Type 1 | Reference data, the current value is kept |
| `dim_status` | junk dimension | Every combination of price type and value status, instead of flags in the fact |
| `dim_vessel` | SCD Type 2 | Versions by IMO, MMSI and flag. Name, type and size are Type 1 (latest value) |

## Keys

- **Surrogate keys** are `xxhash64` of the business key. Every table computes the same key without a lookup.
- **Special members** handle missing references:
  - `-1` Unknown: the reference row has not arrived yet;
  - `-2` Not applicable: for example, a retail price has no hub;
  - `-3` Not yet: for example, a tanker that has not departed yet.
  No foreign key in gold is ever NULL.
- **Role-playing dates.** The port-call fact has entered, moored and departed date and time keys, all pointing to `dim_date` and `dim_time`.

## Modelling decisions

- **Retail and spot prices share one fact.** Retail rows have hub `-2`, so they are never counted twice through a hub.
- **Supply and price facts have different grains**, so they are compared only through shared dimensions (drill-across), never joined directly.
- **Latest revision wins.** EIA revises past weeks. Silver keeps every version, and gold keeps the latest one per week with `max_by(..., loaded_at)`.
- **Vessel history is SCD2.** When a vessel changes its flag or MMSI, the old row is closed and a new one opens. Lookups use half-open intervals `[effective_from, effective_to)`, so a timestamp on the boundary matches exactly one version.

## Port calls

A port call is one visit of one tanker to a terminal zone. The fact is built from AIS positions:

1. **Gaps split calls.** Positions are sorted by time per vessel and zone. If two positions are more than 6 hours apart, a new call starts (lag and a running sum over a window).
2. **Moored** when the vessel is in navigation status 5 (moored) and its speed is at most 0.5 knots.
3. **Departed** when no position arrives for 6 hours, measured against the current time.
4. **Arrival draught** is the latest draught reported that started up to one hour after the vessel entered the zone.

The fact is computed with a `now` parameter, so tests can use fixed times.

## Security

- **Row filter** `area_rows` on `dim_area`: regional analysts see their own region and the U.S. total.
- **Column mask** `price_mask`: spot prices are hidden from regional analysts.
- **Tags**: `refinery_access_key` (area) and `refinery_sensitivity` (price) are set on columns in `governance/`. The policies match on the tags, so a new table only needs the right tags.
- Groups get access, never single people.

## Tests

Each gold table has pytest tests on a local Spark session:
- the DDL matches the expected columns;
- boundary values (for example, `day_part` at 06:00 and 12:00, and the 6-hour port-call gap);
- key consistency (the same business key gives the same `xxhash64`, and special members are never reused);
- SCD2 versions do not overlap.

## Dashboard

The **Refinery Analytics** dashboard is built on gold. It has two pages:
- **Market** (Q1–Q5): supply and price questions across the whole U.S.;
- **Regional** (Q6–Q7): a region next to the U.S. total. Q7 shows weekly tanker arrivals by region, excluding anchorages so that one visit is not counted twice.

The dashboard is in `dashboards/refinery_analytics.lvdash.json` and runs with the viewer's own rights (`embed_credentials: false`), so ABAC applies to each viewer.