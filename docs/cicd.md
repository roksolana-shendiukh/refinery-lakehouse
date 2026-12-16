# CI/CD

![CI/CD](images/cicd.png)

Every change reaches PROD the same way: a pull request, green checks, one approval, a merge to `main`,
and an automatic deploy. Nobody deploys PROD from a laptop.

## Workflows · `.github/workflows/`

| Workflow | Trigger | What it does |
|---|---|---|
| `pull-request-checks` | every PR | `uv sync --locked`, `ruff check`, `ruff format --check`, `pytest`, `bundle validate -t dev` |
| `infra-prod` | changes in `infra/` | On a PR: `terraform fmt`, `validate`. After merge: `plan` → `apply` as `refinery-prod-infra` |
| `deploy-prod` | push to `main` | Build the wheel → `bundle validate` → `bundle plan` → `bundle deploy -t prod` as `refinery-prod-ci` |
| `assistant-start` / `-stop` / `-eval` | manual | Vector Search and the assistant app on demand, MLflow evaluation |
| `live-demo-start` / `-stop` | manual | Start or stop the live map |

## Practices

| Practice | How |
|---|---|
| PROD only from `main` | Deploy on merge, never from a laptop |
| Linear history | Squash merges, no merge commits |
| Reviewed changes | 1 approval required |
| Green checks first | ruff, 592 tests, bundle validate |
| Plan before deploy | `terraform plan`, `bundle plan` |
| Remote state | Terraform state in HCP Terraform (workspace `refinery-infra-prod`), outside GitHub; `plan` and `apply` run in GitHub Actions |
| Drift reset | Every deploy brings PROD back to what is in Git |
| Serialized deploys | Concurrency groups `deploy-prod`, `infra-prod`, `assistant`, `live-demo` |
| Protected tables | `prevent_destroy` on Terraform tables and tags |
| Secrets never in Git | Key Vault for the workspace, GitHub environment secrets for CI |
| Terraform + Bundles | Tables, table grants and tags in Terraform; jobs, pipelines and apps in the bundle |
| Dependabot | Weekly updates for GitHub Actions and uv; `pyspark` stays pinned to the serverless Spark version |
| Short-lived credentials | OAuth M2M tokens that last one hour |
| Least privilege | Separate service principals for Terraform and for the bundle |
| Rollback by revert | `git revert` → merge → CI redeploys `main` |

## Why OAuth M2M, not a PAT or OIDC

- **Not a PAT:** a personal access token is long-lived and tied to a person.
- **Not OIDC:** GitHub OIDC federation would remove the stored client secret, but it needs an account admin to create a federation policy.
- **So OAuth M2M:** the service principal's secret lives only in the GitHub `prod` environment and is exchanged for one-hour tokens.

## Reliability details

- The Databricks CLI runs from its pinned Docker image (`0.296.1`), which already includes Terraform and the Databricks provider, so a deploy downloads nothing from github.com.
- The Terraform provider for `infra-prod` is installed from a mirror fetched through the GitHub API.
- `bundle plan` is retried up to 3 times, because the plan step occasionally fails on a network hiccup.
