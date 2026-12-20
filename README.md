# Refinery

**One data platform for U.S. petroleum supply, prices and oil deliveries by tanker.**

Refinery is a lakehouse on Azure Databricks. It brings together weekly EIA market data, live tanker
traffic from AIS and EIA articles, and turns them into dashboards, a live map and an AI assistant,
all governed in Unity Catalog and deployed by CI/CD.

![Architecture](docs/images/architecture.png)

## Why it exists

| | Pain | What Refinery gives |
|---|---|---|
| **Market analysts** (weekly) | Data spread across many EIA reports | All supply and price data in one place, one market dashboard |
| **Regional analysts** (weekly) | Hard to compare a region with the whole U.S. | Their own region next to the U.S., nothing extra (ABAC) |
| **Coastal operations** (live) | Tanker arrivals known too late | A live map of tankers and port queues within minutes |

Behind them, **data engineers** watch a data quality dashboard, so everyone can trust the numbers.

## Data

| Source | Mode | Volume |
|---|---|---|
| EIA API | weekly · pull | 466K rows, ≈ 150 MB, full weekly history since 2009 |
| AIS stream | live · push | ≈ 9 messages/s, ≈ 430 MB a day, 3 U.S. coastal areas |
| Reference CSVs | on change | 7 tables, 361 rows: link EIA codes and AIS positions to ports and regions |
| EIA articles | on demand | 218 pages (216 articles + 2 STEO sections), 545 chunks for the assistant |

## What was built

- **Medallion lakehouse.** Bronze keeps every source as it arrives, silver cleans and checks it with DQX, and gold is a fact constellation with 3 facts and 9 dimensions.
- **Weekly batch.** `refinery-eia-ingest` runs every Thursday: fetch → bronze → silver → DQ metrics → gold → ABAC policies.
- **Live streaming.** A producer pushes AIS through Zerobus into Delta. A live pipeline keeps the latest state of each vessel, and a Databricks App shows it on a map.
- **Analytics.** The Refinery Analytics dashboard answers 7 business questions. One dashboard serves two views, and ABAC decides what each group sees.
- **Data quality.** 108 DQX checks in six DQ dimensions, quarantine tables with the reason for every rejected row, and a DQ dashboard.
- **AI assistant.** RAG over EIA articles with Vector Search and Model Serving. It always cites sources, refuses when nothing is found, and is evaluated with MLflow.
- **Platform.** Terraform and Databricks Asset Bundles, GitHub Actions, one service principal per job, ABAC on gold, and secrets in Key Vault.

## Team

| | Area | Work |
|---|---|---|
| [**Roksolana Shendiukh**](https://github.com/roksolana-shendiukh) | Platform & Streaming | Subject area and data sources, architecture and data modeling, streaming, CI/CD, security |
| [**Natalya Martuniyk**](https://github.com/natalyamartuniyk) | Bronze & Gold | EIA ingest and bronze tables, gold star schema, analytics dashboard |
| [**Danylo Shurko**](https://github.com/dan-vader) | Silver & Data Quality | Silver for EIA and AIS, data quality with DQX, DQ dashboard |
| [**Oleksii Yakymchuk**](https://github.com/olesJS) | AI Application | RAG pipeline, AI assistant, assistant evaluation with MLflow |

## Documentation

| Topic | Details |
|---|---|
| Architecture | [docs/architecture.md](docs/architecture.md) |
| Dashboard | [docs/dashboard.md](docs/dashboard.md) |
| Data modeling | [docs/data-modeling.md](docs/data-modeling.md) |
| Bronze layer | [docs/bronze.md](docs/bronze.md) |
| Gold layer | [docs/gold.md](docs/gold.md) |
| Streaming and the live map | [docs/streaming.md](docs/streaming.md) |
| AI assistant | [docs/ai-assistant.md](docs/ai-assistant.md) |
| CI/CD | [docs/cicd.md](docs/cicd.md) |
| Security | [docs/security.md](docs/security.md) |
| Data quality | [docs/data-quality.md](docs/data-quality.md) |
| Monitoring | [docs/monitoring.md](docs/monitoring.md) |

## License

[MIT](LICENSE)
