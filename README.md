# Walmart Databricks data pipeline

This project extends the existing parent PostgreSQL/uv workspace. It does not
replace the parent CSV loader or create a second source database connection
implementation.

## Layers

- Bronze: full PostgreSQL copies with `ingestion_timestamp` and `source_table`
  in the existing `workspace.bronze` schema.
- Silver: dbt staging tables in `walmart_catalog.silver`.
- Gold: order, sales, product, customer, store, and employee models in
  `walmart_catalog.gold`, including the sales OBT.

The PostgreSQL source table list is discovered from `information_schema` at
runtime. The six verified Walmart tables are required; additional base tables
in the configured source schema are discovered and included. Full overwrite
ingestion is the initial strategy. Primary-key and `updated_timestamp`
metadata are retained for a future incremental strategy, which is not enabled.

## Local setup

From the workspace root, sync all members of the existing uv workspace:

```powershell
uv sync --all-packages --locked --link-mode copy
```

The bundle uses the already-installed `walmart-dev` Databricks CLI profile.
The dbt profile in `dbt\profiles.yml` contains no credential values. For local
dbt commands, select the CLI profile in the current PowerShell session:

```powershell
$env:DATABRICKS_CONFIG_PROFILE = "walmart-dev"
..\.venv\Scripts\dbt.exe debug --project-dir .\dbt --profiles-dir .\dbt --target local
```

## PostgreSQL secrets

The Databricks secret scope configured by the bundle is `walmart-postgres`.
Add `DB_USER` and `DB_PASSWORD` to that scope using the Databricks workspace
secret UI or another approved secret-management workflow. Do not copy values
from the parent `.env` into this repository, a command line, or chat. The job
fails explicitly if either secret is missing.

The PostgreSQL hostname, port, database, and schema are non-secret bundle
variables and default to the verified source configuration.

## Bundle workflow

From this directory:

```powershell
databricks bundle validate --strict --target dev --profile walmart-dev
databricks bundle deploy --target dev --profile walmart-dev
databricks bundle summary --target dev --profile walmart-dev
databricks bundle run walmart_ingestion --target dev --profile walmart-dev
```

The job runs PostgreSQL connectivity checks before ingestion, then dbt Silver,
Gold, and tests in dependency order. A failed task prevents its downstream
tasks from running. The Free Edition serverless network allowlist may prevent
the PostgreSQL connection; a failed connection is reported, not converted to
a successful or empty ingestion.

## Airflow orchestration

The Airflow 3.4.1 Docker Compose project is in `airflow\`. It mounts this
existing `dbt\` project read-only at `/opt/airflow/walmart_project`; the dbt
CLI and adapter are installed in a separate `/opt/airflow/dbt_venv`.
`airflow\.env` supplies the Databricks host, SQL warehouse HTTP path, existing
job ID, and token. Set `DATABRICKS_TOKEN` locally before triggering a DAG; do
not commit the token or copy it into chat.

From `airflow\`, build and initialize the local Airflow services:

```powershell
docker compose build
docker compose up airflow-init
docker compose up -d
docker compose ps
docker compose run --rm airflow-worker airflow dags list
docker compose run --rm airflow-worker airflow dags list-import-errors
docker compose exec airflow-worker /opt/airflow/dbt_venv/bin/dbt --version
```

The DAGs are `walmart_databricks_ingestion`, `walmart_dbt_silver`,
`walmart_dbt_gold`, and `walmart_pipeline_master`. Trigger the master DAG
manually for the initial validation:

```powershell
docker compose exec airflow-worker airflow dags trigger walmart_pipeline_master
```

The Databricks task selects only `postgres_connectivity` and `bronze_ingestion`
from the existing Databricks job, so dbt runs once in Airflow rather than being
duplicated. The master DAG remains unscheduled until its initial manual run
succeeds; it can then be scheduled daily for 11:00 Asia/Kolkata. No dbt
snapshots are currently defined, so the snapshot task logs a skip until
snapshot SQL files are added.

The local UI is `http://localhost:8080` (`airflow` / `airflow`).