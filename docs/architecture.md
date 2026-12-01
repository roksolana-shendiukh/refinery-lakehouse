# Architecture

![Architecture](images/architecture.png)

Refinery runs on Azure Databricks in three flows: batch for the dashboards, streaming for the live map,
and RAG for the AI assistant. Unity Catalog governs every table in them.

## Key decisions

- **Lakehouse, not separate systems.** Weekly reports, live positions and articles all land in Delta tables in one catalog. Then one set of grants, tags and lineage covers everything.
- **Push for live data, pull for weekly data.** AIS arrives every few seconds, so a producer pushes it. EIA publishes once a week, so a scheduled job pulls it.
- **Zerobus instead of a message broker.** There is one producer and one destination, a Delta table. Zerobus writes straight into it, serverless and governed by Unity Catalog, with no Kafka cluster and no separate consumer to run.
- **Reference data is ours.** Seven CSVs in the repo map EIA codes to products, grades, regions and hubs, and map terminal zones (polygons) to regions. This is the bridge between AIS and EIA: a tanker in the Houston zone belongs to the same region, R30, as the Gulf Coast prices.
- **Infrastructure split by owner.**
  - **The bundle** (`databricks.yml`, `resources/`) deploys jobs, pipelines, apps, dashboards, schemas and schema grants.
  - **Terraform** (`infra/`) owns what must never be recreated, such as the landing table, plus table grants and governed tags.
- **Two environments.**
  - **DEV** runs on Databricks Free Edition, deployed by the developer.
  - **PROD** runs on Azure Databricks, deployed only by GitHub Actions from `main`.
- **Secrets in Azure Key Vault.** The EIA API key and the CARTO key are read only by service principals.

## Where things live

```
resources/    bundle: jobs, pipelines, apps, dashboards, schemas
infra/        Terraform: landing / RAG / DQ tables, table grants, governed tags
data/reference/  reference CSVs
src/ais_producer/  AIS → Zerobus producer
src/refinery/live/ live pipeline SQL
src/apps/     live map and assistant apps
governance/   ABAC policies on gold
```
