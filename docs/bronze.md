# Bronze layer

Bronze is the system of record. It keeps each source exactly as it arrived, so any later layer can be rebuilt from it.

## What is in bronze

| Table | Source | Content |
|---|---|---|
| `eia_supply_raw` | EIA API, weekly supply | One row per API record, every value as text |
| `eia_price_raw` | EIA API, retail and spot prices | Same as above |
| `ref_*_raw` (7 tables) | Reference CSV files in the repo | Areas, hubs, products, grades, terminal zones, flag codes |

The AIS landing table (Zerobus) belongs to the streaming part and is described in `streaming.md`.

## Rules

- **No changes.** No casting, filtering or deduplication. Bronze keeps what the source sent, including bad values. Checks and quarantine start in silver.
- **Schema on read.** Every column is text, so a change in the source never breaks the load.
- **Lineage columns.** Every table keeps:
  - `source_file`: the file or API response the row came from;
  - `ingested_at`: the timestamp when the row was loaded;
  - `load_date`: the calendar date of the load (`ingested_at` cast to a date);
  - `_rescued_data`: values that did not match the schema, kept instead of lost.

## How EIA data arrives

1. The job `refinery-eia-ingest` runs every Thursday at 06:00 (`fetch_eia` → `refresh_bronze` → `refresh_silver` → `save_dq_metrics` → `refresh_gold` → `apply_gold_policies`).
2. `EiaClient` calls the EIA API. It retries three times on rate limits (429), server errors (500, 502, 503, 504) and requests that get no response at all. After the last attempt it raises a clear error that names the URL and the number of attempts.
3. The first complete load fetches all history. After that, each run fetches the last 8 weeks (`LOOKBACK_WEEKS = 8`). EIA sometimes publishes revisions of past weeks, so the lookback picks them up.

## Why the lookback matters

If a Thursday run fails, nothing is lost: the next successful run covers the missed weeks as well, as long as they fall inside the 8-week window. This was the case in November 2026, when the EIA data endpoint timed out for several days.
