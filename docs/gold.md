# Gold layer

Gold is a star schema for analysis: three facts share nine conformed dimensions. The dashboard and the analysts query only gold.

<img src="images/gold-model.png" alt="Gold star schema" width="700">

## Facts

| Fact | Type | Grain |
|---|---|---|
| `fact_periodic_supply_weekly` | periodic snapshot | product × area × week, with `rate_kbd` |
| `fact_periodic_price_weekly` | periodic snapshot | grade × market (area or hub) × week, with `price` |
| `fact_accumulating_port_call` | accumulating snapshot | one tanker visit to a terminal zone, from arrival to departure |

A periodic snapshot records the state of the market every week, so each week adds new rows and old rows never change. An accumulating snapshot has one row per process. It is filled in as the process moves on: the row is created at arrival, then gets the mooring and departure times.

## Dimensions

| Dimension | Type | What it holds |
|---|---|---|
| `dim_date` | generated | Calendar: date, month, quarter, year |
| `dim_time` | generated | Minute of the day with `day_part` |
| `dim_area` | SCD1 | Hierarchy country → region → subregion, flattened into one row with `parent_area_sk` |
| `dim_hub` | SCD1 | Spot price hubs and the area each one serves |
| `dim_product` | SCD1 | Products with family and unit |
| `dim_fuel_grade` | SCD1 | Grades with price unit |
| `dim_status` | junk | Every combination of price type and value status |
| `dim_port` | SCD1 | Terminal zones with type and boundary |
| `dim_vessel` | SCD2 | Vessel versions by IMO, MMSI and flag. Name, type and size are the latest value |

The area hierarchy is flattened on purpose: each area has one row, and it points to its parent. Each hub serves exactly one area, so `served_area_bk` is a plain attribute, not a bridge table.

## Keys

- **Surrogate keys** are `xxhash64` of the business key. Every table computes the same key without a lookup.
- **Date and time keys** are readable: `date_sk` is `yyyyMMdd`, `time_sk` is `hhmm`.
- **Special members** handle missing references:
  - `-1` Unknown: the reference row has not arrived yet;
  - `-2` Not applicable: a retail price has no hub;
  - `-3` Not yet: a tanker that has not departed yet.
  No foreign key in gold is NULL.

## Modelling decisions

- **Retail and spot prices share one fact.** Retail rows have `hub_sk = -2`, so a hub never counts the same price twice.
- **Supply and price have different grains.** They are compared only through shared dimensions (drill-across), never joined to each other.
- **Latest revision wins.** Silver keeps every EIA version. Gold keeps the one with the latest `loaded_at` for each week (`max_by`).
- **Vessel history is SCD2.** A flag or MMSI change closes the old row and opens a new one. Lookups use `[effective_from, effective_to)`, so a timestamp on the boundary matches exactly one version.

## Port calls

`fact_accumulating_port_call` is built from AIS positions in the zones:

1. **A gap starts a new call.** Positions of one vessel in one zone are split when they are more than 6 hours apart.
2. **Entered** is the first position of the call. **Moored** is the first position with navigation status 5 and speed of at most 0.5 knots.
3. **Departed** is set when no position arrives for 6 hours, counted from the current time.
4. **Arrival draught** is the latest draught reported up to one hour after entry.
5. **Wait and berth hours** are the time from entry to mooring, and from mooring to departure.

The fact takes `now` as a parameter, so tests can use fixed times.

## ABAC on gold

Gold access is set by tags, not by table. Each column says what it is, and the policies match columns by their tags:

| Column | Tag | Value |
|---|---|---|
| `area_sk` (in supply, price and port-call facts) | `refinery_access_key` | `area` |
| `hub_sk` (in the price fact) | `refinery_access_key` | `hub` |
| `price` (in the price fact) | `refinery_sensitivity` | `price` |

Two policies apply to everyone except `refinery_market_analysts`:

- **Row filter `area_rows`.** A regional analyst sees the U.S. total and the region named by their group, `refinery_region_<area_bk>`. A subregion counts as its region. Market analysts see every row.
- **Column mask `price_mask`.** Retail prices (`hub_sk = -2`) stay visible. Spot prices at any hub, known or not, show as NULL.

A new region needs a new group with the matching name. The policy itself does not change.

The grants and the group list are in [security.md](security.md). The SQL is in `governance/gold_abac.sql`.

## Tests

Each gold table has pytest tests on a local Spark session:

- the DDL matches the expected columns;
- boundary values (for example, `day_part` at the edges of its range, and the 6-hour gap);
- key consistency: the same business key gives the same `xxhash64`, and special members are never reused;
- SCD2 versions do not overlap.

## Known limitations

- **Port calls exist only while the producer runs.** AIS data is collected only during demos, so some weeks have no tanker arrivals.
- **Departed is a guess.** Six silent hours mean departed. A vessel that stops sending AIS for a day can be recorded as departed too early.
- **ABAC needs groups.** A regional analyst without a `refinery_region_<area_bk>` group sees no rows at all.