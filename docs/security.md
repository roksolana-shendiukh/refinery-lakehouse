# Security

Access in Refinery follows two rules: every job runs as its own service principal with only the
privileges it needs, and people get access only through groups.

## Identities · one service principal per job

A leaked secret is limited to one job.

| Service principal | Privileges |
|---|---|
| `refinery-prod-ci` | Owns schemas and pipeline tables · SELECT on the landing table · SELECT, MODIFY on RAG tables and DQ metrics · ASSIGN on governed tags · READ on the EIA key |
| `refinery-prod-infra` | USE_SCHEMA, CREATE_TABLE on bronze, silver, quality, rag · owns Terraform tables · MANAGE on governed tags |
| `refinery-ais-producer` | USE_SCHEMA on bronze · SELECT, MODIFY on the landing table |
| `refinery-live-map` | USE_SCHEMA, SELECT on live · CAN_USE on the warehouse · READ on the CARTO key |
| `refinery-assistant` | SELECT on the vector index · SELECT, MODIFY on the request log · CAN_QUERY on the model endpoint · CAN_USE on the warehouse |

## Access by group

Access is given only to groups, never to single people.

| Group | Gold rows | Spot prices | Analytics | Data quality | Live map | Assistant |
|---|---|---|---|---|---|---|
| Market analysts | all regions | exact | ✓ | – | – | ✓ |
| Regional analysts | own region + U.S. | masked | ✓ | – | – | ✓ |
| Data engineers | – | – | – | ✓ | – | ✓ |
| Coastal operations | – | – | – | – | ✓ | – |

## Controls

| Control | How |
|---|---|
| ABAC on gold | Row filter by region and a spot price mask (`governance/`) |
| Governed tags | `refinery_access_key`, `refinery_sensitivity`, managed in Terraform and matched by the policies |
| Unity Catalog grants | Schemas in the bundle, tables in Terraform |
| App access per group | CAN_USE only for the groups that need it |
| Secrets in Key Vault | READ for service principals only |
| Short-lived tokens | OAuth M2M, 1 hour |

## Findings · outside the project's control

- **Catalog open to all users:** ALL PRIVILEGES for one broad group bypasses the table grants.
- **Admins bypass app access:** every member of the admin group can open every app.
- **A foreign service principal is admin:** an identity outside the project can change the project's jobs and apps.
