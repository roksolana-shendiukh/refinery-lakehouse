# Monitoring and observability

**Monitoring** shows that something is broken, **observability** explains why, and **alerting** makes
sure a person finds out in time. A data pipeline needs one more layer than a web service: a job can
finish with success and still write an empty, incomplete or stale table. So Refinery watches two
things: whether the code runs and whether the data is right.

## Signal map

What can go wrong, how it becomes visible and who finds out.

| What goes wrong | How it becomes visible | Who finds out |
|---|---|---|
| The AIS producer stops or the feed goes silent | The landing table gets no new rows; SQL alert after 20 min | Email to the owner |
| The AIS feed is silent while the connection is alive | Watchdog reconnects after 120 s without data; heartbeat log line | Producer log |
| Zerobus rejects or fails records | `failed` count and last error in the heartbeat; the producer stops after a 600 s retry budget | Producer log, exit code 1 or 2 |
| The producer cannot keep up | Buffer full: the oldest positions are dropped and logged | Producer log |
| Wrong values arrive from EIA, AIS or a reference file | DQX: an error keeps the row out of silver, a warning flags it; both go to quarantine | DQ dashboard |
| More rows are rejected than usual | Rejected and warning rows per run, from the metrics history | DQ dashboard |
| EIA rewrites old values | Revised rows per EIA load | DQ dashboard |
| A table stops updating | Freshness per table: EIA late after 8 days, stale after 15; AIS late after 1 h, stale after 24 h | DQ dashboard |
| The live map shows old data | Header badge: `Live · N s ago`, `Refresh failed · data from …` or `No data yet` | The map user |
| The weekly job `refinery-eia-ingest` fails | Run history in Lakeflow Jobs; `timeout_seconds` stops a hanging task | **Nobody automatically** (see next steps) |

## Observability

| Pillar | In Refinery |
|---|---|
| **Logs** | The producer logs at INFO for normal events, WARNING for a failure it works around (a stream recreated after a retry) and ERROR when it stops. Every 60 s a heartbeat line reports messages received, reconnects, silences, acknowledged and failed records and the time since the last acknowledgement. |
| **Metrics** | `quality.dq_summary_metrics` is the run log: one row per metric, table and run (input, error, warning and valid rows, and each check). Trends on the DQ dashboard are built from it. |
| **Traces** | The assistant evaluation records an MLflow trace for every question, with the model calls and searches inside it. |
| **Lineage** | Unity Catalog shows which tables, dashboards and apps depend on a table, so the impact of a broken table is visible. |

**Observability in the data itself.** Part of the context lives in the tables and stays after the logs are gone:

- `received_at` in the landing table and `loaded_at` in silver say when a row arrived, which is the basis of every freshness check;
- `source_file` says which file a bronze or silver row came from;
- quarantine keeps every flagged row with the check, the columns and the message, so a rejected row can be investigated instead of being lost.

## Alerting

Refinery has one alert, `Refinery: AIS landing table freshness`, defined in the bundle.

| Property | Value | Why |
|---|---|---|
| Type | Absence of signal | A producer that has died cannot report it itself |
| Symptom | Minutes since the last row in `zerobus_ais_messages` | It is what the live map feels, and it covers many causes: laptop asleep, feed down, wrong credentials, Zerobus failing |
| Threshold | Static: more than 20 min | AIS sends several messages per second, so 20 min of silence is never normal |
| Schedule | Every 15 min | A stop is noticed within about half an hour |
| No data at all | Counts as triggered | An empty table is a failure, not a pass |
| Context | The message says how long the table has been silent and what to check: the producer and its last heartbeat line | The person who gets it knows what to do |
| Runs as | A service principal | It does not depend on a person's account |
| Default state | Paused | With the producer off it would fire every 15 min; an alert that fires for no reason teaches people to ignore it |

## SLO (proposal)

The project had no formal targets. These follow from the schedule and the alert threshold.

| Data | SLI | SLO |
|---|---|---|
| EIA silver tables | Week in which silver is refreshed by Thursday 12:00 UTC (the job starts at 06:00 UTC) | 99% of weeks in a quarter |
| AIS landing table | Share of time without a gap longer than 20 min while the producer runs | 99% of a month |

For the AIS target the error budget is (100% − 99%) × 720 h = **7.2 hours a month**. For the weekly EIA
target, 1% of 13 weeks is less than one week, so in practice no miss is allowed.

## Next steps

Sorted by value for the effort.

| # | Today | Improvement |
|---|---|---|
| 1 | Jobs have no failure notifications and no retries | `email_notifications.on_failure` and `max_retries` on every job and task |
| 2 | No freshness alert for EIA | A SQL alert on `max(loaded_at)` of the EIA silver tables, like the AIS one |
| 3 | No baseline for duration and volume | Alert when a run takes twice the median of recent runs, or the row count is more than 3 standard deviations from the mean |
| 4 | The SLO above is only a proposal | Agree on it with the data consumers and track it on the dashboard |
| 5 | No runbooks | One page per alert: what it means, where to look, common causes, how to fix, whom to tell |
| 6 | Producer logs stay on the machine | Send them to a central log store, structured as JSON |
| 7 | Job runs and costs are not tracked | Dashboards on the Databricks system tables for job runs and billing |

## See also

- [streaming.md](streaming.md): the producer, its heartbeat and the alert
- [data-quality.md](data-quality.md): DQX checks, quarantine and the DQ dashboard
- [cicd.md](cicd.md): how changes reach PROD
