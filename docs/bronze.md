# Bronze layer

Bronze keeps every source exactly as it arrived, so any later layer can be rebuilt from it.

<img src="images/bronze-model.png" alt="Bronze tables" width="700">

## Tables

| Table | Source | Content |
|---|---|---|
| `eia_supply_raw` | EIA API, weekly supply | One row per record, every value as text |
| `eia_price_raw` | EIA API, retail and spot prices | Same as above |
| `ref_area_raw` | Reference CSV | Areas with level, parent and coastal flag |
| `ref_hub_raw` | Reference CSV | Hubs and the area each one serves |
| `ref_product_raw` | Reference CSV | Products with family and unit |
| `ref_fuel_grade_raw` | Reference CSV | Grades with source unit and product |
| `ref_eia_product_raw` | Reference CSV | Mapping from EIA product and price type to our grade |
| `ref_terminal_zone_raw` | Reference CSV | Terminal zones as WKT boundaries |
| `ref_mid_raw` | Reference CSV | Country for each MID (the first three digits of an MMSI) |

The AIS landing table (`zerobus_ais_messages`) belongs to the streaming part.

## Rules

- **No changes.** No casting, filtering or deduplication. Bad values stay in bronze, and checks start in silver.
- **Schema on read.** Every column is a string, so a change in the source does not break the load.
- **Lineage columns.** Every table keeps:
  - `source_file`: the file the row came from;
  - `ingested_at`: when the row was loaded;
  - `load_date`: the calendar date of that load;
  - `_rescued_data`: values that did not fit the schema, kept instead of lost.

## EIA ingest

<img src="images/refinery-eia-ingest.png" width="700">

The job `refinery-eia-ingest` runs every Thursday at 06:00:

`fetch_eia` → `refresh_bronze` → `refresh_silver` → `save_dq_metrics` → `refresh_gold` → `apply_gold_policies`

- **Retries.** `EiaClient` retries three times on rate limits (429), server errors (500, 502, 503, 504) and requests that get no response at all. After the last attempt it raises an error with the URL and the attempt count. The API key never goes into an error message.
- **First load.** The first complete load fetches all history.
- **Lookback.** After that, each run re-reads the last 8 weeks (`LOOKBACK_WEEKS = 8`). EIA revises recent weeks, so the lookback picks up the new values.

## Known limitations

- **Lookback is 8 weeks.** A revision older than that is never picked up. A full reload would fix it, but it is not automated.
- **No fallback source.** When the EIA data endpoint times out, the run fails. In November 2026 it failed for several days, and nothing in the pipeline could fetch the data another way.
- **Text in bronze.** Every value is a string, so type errors show up only in silver.