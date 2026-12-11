# Data quality

Every row is checked with [DQX](https://databrickslabs.github.io/dqx/) on its way from bronze to silver.
A row with an error stays out of silver, a row with a warning stays in, and both land in quarantine
with the reason. Gold reads only silver, so the dashboards are built on checked data only.

![Data quality architecture](images/dq-architecture.png)

## Why DQX

Lakeflow expectations can warn, drop a row or fail the update, and they count failures in the
pipeline event log. That is enough to stop bad data, but not to explain it. DQX keeps the explanation.

| Need | Lakeflow expectations | DQX |
|---|---|---|
| Why a row failed | Only a count per expectation in the event log | Every flagged row carries the check, the columns and the message |
| What happens to a bad row | Dropped and lost, or the whole update fails | Kept in a quarantine table, with an error or a warning level |
| Checks across rows and tables | Row-level SQL conditions only | Built-in unique key, foreign key, geometry and pattern checks |
| Metrics | Pass and fail counts per expectation | Summary metrics per run and per check, with a fingerprint of the rule set |
| Where checks are kept | Decorators inside the pipeline code | Metadata: code, YAML or a Delta table, loaded by the same engine |
| Where checks run | Inside a Lakeflow pipeline | In a pipeline, a job or a notebook, batch and streaming, and in unit tests on local Spark |

**In short:** expectations answer "how many rows failed", DQX also answers "which rows, which check
and why", and keeps those rows for a fix instead of losing them.

## How a row is checked

| Result of the checks | In silver | In quarantine |
|---|---|---|
| No problems | yes | no |
| Warnings only | yes | yes |
| At least one error | no | yes |

- The checks run **once per table**, in a temporary view. Silver and quarantine both read that view, so they never disagree.
- An **error** means the row is wrong and would break gold: a missing key, a negative supply, a spot price without a hub.
- A **warning** means the row is usable but needs attention: a value withheld by EIA, an unknown area, a speed outside the AIS range.
- Every check has a name `<table>.<column>.<rule>`, for example `eia_price.hub_bk.spot_not_null`. The same name appears in quarantine, in the metrics and on the dashboard.

## DQ dimensions

The 108 checks cover six data quality dimensions.

| Dimension | Question | Checks | Examples |
|---|---|---:|---|
| Completeness | Is the value there? | 58 | every key and `loaded_at` is not null; a value is not withheld by EIA |
| Validity | Is the value within its allowed range? | 9 | supply is not negative, price is positive, AIS speed 0 to 102.2 knots, draught 0.1 to 30 m |
| Uniqueness | Is the key unique? | 9 | one row per `area_bk`, `hub_bk`, `port_bk`; one MMSI per vessel and start time |
| Consistency | Do related values agree? | 16 | `area_bk` exists in `ref_area`; a spot price has a hub, a retail price has none; a value is set exactly when its status is ok |
| Accuracy | Does the value match the real world? | 14 | `report_week` is a Friday, MMSI has nine digits, `price_type` is retail or spot, a terminal polygon is valid |
| Timeliness | Is the data on time? | 2 | an AIS event is not in the future; freshness of every table on the dashboard |

## Checks

**108 checks on 12 silver tables:** 71 errors and 37 warnings.

| Table | Checks | Errors | Warnings |
|---|---:|---:|---:|
| `eia_supply` | 9 | 5 | 4 |
| `eia_price` | 15 | 12 | 3 |
| `ref_area` | 10 | 7 | 3 |
| `ref_hub` | 6 | 3 | 3 |
| `ref_product` | 8 | 5 | 3 |
| `ref_fuel_grade` | 8 | 3 | 5 |
| `ref_eia_product` | 9 | 8 | 1 |
| `ref_terminal_zone` | 10 | 5 | 5 |
| `ref_mid` | 6 | 4 | 2 |
| `ais_zone_positions` | 7 | 5 | 2 |
| `ais_vessel_static` | 10 | 5 | 5 |
| `vessel_mmsi_map` | 10 | 9 | 1 |

| Check type | DQX function | Count |
|---|---|---:|
| Required value | `is_not_null` | 56 |
| Business rule | `sql_expression` | 29 |
| Unique key | `is_unique` | 8 |
| Reference exists | `foreign_key` | 7 |
| Allowed values | `is_in_list` | 6 |
| Valid geometry | `is_ogc_valid` | 1 |
| Pattern | `regex_match` | 1 |

## Quarantine

A quarantine table has the same columns as its silver table, plus two DQX result columns:
`_errors` and `_warnings`. Each holds one item per failed check: its name, message, columns,
function, run and the fingerprint of the rule. Every quarantine table lives in the `quality` schema
as `<table>_quarantine`.

![Quarantine and metrics tables](images/dq-schema.png)

## Pipeline

Each silver table has a checked view. Silver and quarantine read it, and so do the summary metrics.
AIS silver runs as streaming tables, and it also drops a repeated position (same MMSI and event time)
that arrives within 3 hours of the first one.

![AIS silver pipeline](images/dq-pipeline.png)

## Beyond row checks

| Table in `quality` | What it shows |
|---|---|
| `ref_integrity` | Cross-checks between `ref_product` and `ref_fuel_grade`. The two tables point at each other, so these checks run after both are built, one row per problem. |
| `dq_freshness` | Latest load and row count of each EIA silver table. |
| `dq_revisions` | Per EIA load: how many rows were loaded before and how many changed their value. EIA reads the last weeks again on every load, so revised values are expected and tracked. |

## Metrics and history

1. The silver pipeline builds `quality.dq_summary_metrics_latest`: DQX summary metrics of the last run, one row per metric and table (input, error, warning and valid rows, and each check).
2. The `save_dq_metrics` task of the weekly job `refinery-eia-ingest` appends the new runs to `quality.dq_summary_metrics`. A rerun adds nothing: only run IDs that are not in the history yet are appended.
3. The history table is created by Terraform with `prevent_destroy`, because it cannot be rebuilt.

## Dashboard

![Data quality dashboard](images/dq-overview.png)

The data quality dashboard answers three questions for data engineers.

| Question | Widgets |
|---|---|
| Is the last run clean? | Rejected rows, warning rows, revised rows, reference integrity problems |
| What fails and where? | Error types, rejected and warning rows by table, checks that fire in the last run |
| Is it getting better or worse? | Rejected and warning rows per run, revised rows per EIA load, rows in quarantine now, freshness of each table |

**Freshness.** EIA and reference tables are late after 8 days and stale after 15. AIS tables are late
after 1 hour and stale after 24 hours, because AIS data arrives only while the producer runs.

![Rejected, warning and revised rows](images/dq-trends.png)

**Example of a run.** The table below names the exact check behind every flagged row. In this run, one
AIS position had an MMSI that is not nine digits, so it was rejected and kept out of silver. Six EIA
prices out of 91,256 were withheld by EIA: they stayed in silver with a warning.

![Checks that fire in the last run](images/dq-checks.png)

## Next improvement: move the rules out of the code

Today the checks are Python dicts inside the code, next to the transformations. This is the weakest
of the three options DQX supports: a new rule needs a code change and a deploy, and there is no single
place to see all rules of all tables.

| Option | Where the rules are | Status |
|---|---|---|
| Python dicts | Inside the code, next to the transformations | Current |
| YAML in GitHub | Separate files; every rule change is a commit and a review, without touching the code | Next step |
| Delta table | One table for the rules of all tables; a SHA-256 fingerprint links every result to its rules | At scale |

DQX loads and saves checks in all three forms with the same engine, so the move does not change the
checks themselves, only where they are kept.

## Where things live

| What | Path |
|---|---|
| Check helpers (`check`, `valid`, `quarantine`) | `src/refinery/silver/quality.py` |
| Checks per table | `src/refinery/silver/eia.py`, `reference.py`, `ais.py` |
| Silver pipelines | `src/refinery_silver/` (`refinery-silver`, `refinery-ais-silver`) |
| Metrics | `src/refinery/silver/metrics.py`, `src/refinery_silver/save_dq_metrics.py` |
| History table | `infra/quality_tables.tf` |
| Dashboard | `dashboards/data_quality.lvdash.json` |
| Tests | `tests/silver/` |
