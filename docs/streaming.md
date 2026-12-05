# Streaming and the live map

![Streaming](images/streaming.png)

Live AIS positions reach the map in coastal operations in about a minute.

## Producer · `src/ais_producer/`

A small Python service built from parts that each do one job:

| File | Job |
|---|---|
| `ais_source.py` | Subscribes to the feed and yields messages. Has a silence watchdog. |
| `buffer.py` | Bounded buffer between the reader and the sender |
| `record_mapper.py` | Turns a message into the Protobuf record of the landing table |
| `zerobus_sink.py` | Opens, sends, recreates and closes the Zerobus stream |
| `ack_callback.py` | Counts acknowledgements for monitoring |
| `error_policy.py` | Decides RETRY or STOP for an error |
| `backoff.py` | Exponential backoff with full jitter, within a time budget |
| `main.py` | Wires it all together: two tasks, heartbeat, graceful shutdown |

Zerobus SDK calls are blocking, so they run on one dedicated thread (`SinkThread`). The event loop stays free for the reader and the heartbeat.

Run it with `./scripts/run_producer.sh`. Settings come from `config/producer.env`, and the two secrets are asked for without echo and never written to a file.

### 17 streaming patterns

| Pattern | How |
|---|---|
| Push-based ingestion | WebSocket subscription |
| Silence watchdog | Reconnect after 120 s without data, even while pings succeed |
| Decoupling | The reader and sender are separate tasks, so the reader never waits on Zerobus |
| Backpressure | 50K message buffer |
| Load shedding | When full, drop the oldest positions first |
| Priority retention | Vessel static data is kept |
| Protobuf over gRPC | Zerobus SDK, schema checked against the table |
| At-least-once | Zerobus acknowledges a record once it is durable, and the SDK resends unacknowledged records |
| Backoff + jitter | Random wait below a ceiling that doubles from 2 to 60 s |
| Retry budget | 600 s, then the producer stops |
| Fail-fast | Credentials, table or schema errors stop at once |
| Graceful shutdown | 10 s drain, exit codes: 0 stopped, 1 outage, 2 fix the config |
| Schema-on-read | The landing table keeps the raw message as `VARIANT` |
| Latest-state upsert | AUTO CDC, SCD1, one row per MMSI |
| Out-of-order safe | `SEQUENCE BY event_ts` |
| Heartbeat | One log line every 60 s for the feed and for Zerobus |
| Freshness alert | SQL alert when the landing table gets no data for 20 min |

<img src="images/live-alert.png" alt="Freshness alert on the landing table" width="700">

## Live pipeline · `src/refinery/live/`

<img src="images/live-pipeline.png" alt="Live pipeline in Databricks" width="700">

`refinery-ais-live` is a triggered, serverless Lakeflow pipeline.

- **Two streaming tables:** `live_vessel_position` and `live_vessel_info`, via `AUTO CDC … KEYS (mmsi) SEQUENCE BY event_ts`, SCD Type 1. The info table also uses `IGNORE NULL UPDATES`.
- **Reference views:** `live_ref_mid` and `live_ref_terminal_zone`, generated from the CSVs by `scripts/generate_live_reference.py`. A CI test fails if they drift from the CSVs.
- **`live_tankers`:**
  - tankers (AIS types 80–89) from the last 6 hours, with flag, zone and status;
  - zone found with `st_contains`; the smaller zone wins where zones touch;
  - status: `at_berth` (nav status 5), `waiting` (at anchor or under 0.5 kn), otherwise `underway`;
  - `inbound` when the destination names a U.S. port.
- **`live_terminal_congestion`:** waiting, at berth and inbound per zone, with a level (high ≥ 7 waiting, elevated ≥ 3).

## Live map app · `src/apps/live_map/`

A Databricks App (Dash + Leaflet) deployed by the same bundle as the pipeline.

<img src="images/live-app.png" alt="The live map app deployed in Databricks" width="700">

<p>
  <img src="images/live-map-overview.png" alt="Live map: all coasts" width="49%">
  <img src="images/live-map-tanker.png" alt="Live map: tanker details" width="49%">
</p>
<p>
  <img src="images/live-map-congestion.png" alt="Live map: high congestion in San Francisco Bay" width="49%">
  <img src="images/live-map-terminals.png" alt="Terminals ranked by tankers waiting" width="49%">
</p>

- **Map and terminals:**
  - tankers by status: underway, waiting at anchor, at berth;
  - terminal zones colored by congestion;
  - a Terminals tab ranks the zones by tankers waiting, and a click opens the zone on the map.
- **Refresh:** every 15 s, through a cache shared by all viewers, so the warehouse gets one query per interval however many people watch.
- **On failure:** if a refresh fails, the last good data stays on the map, with a badge saying so.
- **Smooth updates:** markers keep stable ids, so a refresh moves them in place without resetting zoom.
- **Access:** reads data as its own service principal. Only `refinery_coastal_operations` can open it.

## Known limitations

- **No auto restart:** the producer runs on a laptop. In production it would run on a VM or in a container with a restart policy.
- **In-memory buffer:** it is lost on a crash, and drops are only logged.
- **Views per query:** the live views are computed on every map query.
