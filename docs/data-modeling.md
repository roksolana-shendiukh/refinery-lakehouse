# Data modeling

## Medallion layers

<img src="docs/images/bronze-model.png" alt="Bronze model" width="600">

<img src="docs/images/silver-model.png" alt="Silver model" width="600">

<img src="docs/images/gold-model.png" alt="Gold model" width="600">

| Layer | Design |
|---|---|
| **Bronze** | Schema-on-read. One raw table per source, every column as text, plus `source_file`, `ingested_at` and `_rescued_data`, so a source change never breaks the load. AIS lands as a `VARIANT` payload. |
| **Silver** | Real types and shared business keys (`_bk`) across all sources. DQX checks send errors to quarantine and flag warnings. Vessel history is SCD2 (`vessel_mmsi_map`). |
| **Gold** | A **fact constellation**: three facts share conformed dimensions with hashed surrogate keys. |

### Gold model

| Fact | Type | Grain |
|---|---|---|
| `fact_periodic_supply_weekly` | periodic snapshot | product × area × week |
| `fact_periodic_price_weekly` | periodic snapshot | grade × market (area or hub) × week |
| `fact_accumulating_port_call` | accumulating snapshot | one tanker visit to a terminal zone, from arrival to mooring to departure |

Shared dimensions: `dim_date`, `dim_time`, `dim_area`, `dim_product`, `dim_fuel_grade`, `dim_hub`, `dim_port`, `dim_vessel` (SCD2), `dim_status`.

## Modeling patterns

- **Grain and traps.** Retail and spot prices share one fact. Retail rows get hub = −2 (Not applicable), so they are never counted twice through a hub. The supply and price facts have different grains, so they are compared only through the shared dimensions (drill-across), never joined directly.
- **SCD strategy.** Reference dimensions are Type 1, keeping the current value. Vessels are Type 2: AUTO CDC keeps every version of the static data, and `vessel_mmsi_map` records which MMSI an IMO used and when.
- **No bridge tables, on purpose.** Each hub serves one area, so `served_area_bk` is a plain attribute. The area hierarchy (country → region → subregion) is flattened onto every row.
- **Conformed dimensions.** Keys are `xxhash64` of the business key, so every table computes the same key without a lookup.
- **Junk dimension.** `dim_status` holds every price type × value status combination, instead of flags in the fact.
- **Additive measures.** Supply (`rate_kbd`) is semi-additive: sum it across areas and products, average it over weeks. Prices are non-additive.
- **Special members.** −1 Unknown, −2 Not applicable, −3 Not yet (for example, a tanker that has not departed yet).
- **Late-arriving data.**
  - EIA revisions keep only the latest version of each week (`max_by` on `loaded_at`).
  - An unknown key gets −1 until its dimension row arrives.
  - Late AIS messages never overwrite newer ones (`SEQUENCE BY event_ts`).

## Data contracts

![Data contracts](docs/images/data-contracts.png)

Every column has a contract: its source, its transformation and a quality rule with a justified level.

| Rule | Why |
|---|---|
| `−1 · −2 · −3` special members | No NULL foreign keys in gold |
| `xxhash64` surrogate keys | The same key everywhere, without lookups |
| `max_by` latest revision | One aggregate, no window sort |
| SCD2 vessel history | Versions by IMO and MMSI |
| DQX levels | `error` → quarantine table, `warning` → kept and flagged |
