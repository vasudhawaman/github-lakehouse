# GitHub Activity Lakehouse

An end-to-end data engineering project: **GH Archive → S3 → Snowflake → dbt → Streamlit**, orchestrated by **Airflow**, provisioned with **Terraform**, and tested/deployed with **GitHub Actions**.

It ingests the hourly dump of every public GitHub event, lands it in S3, loads it into Snowflake as `VARIANT`, models it with dbt (incremental models, SCD2 snapshot, tests), and serves a dashboard: *most-starred repos by language, peak PR hours, bot vs human activity*.

```mermaid
flowchart LR
  A[GH Archive<br/>hourly .json.gz] -->|Airflow / CLI<br/>validate + idempotent upload| B[(S3 raw zone<br/>year/month/day/hour)]
  B -->|COPY INTO or Snowpipe| C[(Snowflake RAW<br/>VARIANT)]
  C -->|dbt| D[STAGING<br/>flatten + dedupe]
  D --> E[MARTS<br/>fct_events, dims, aggregates]
  E --> F[Streamlit dashboard]
  C -. row-count reconciliation .-> G[(OPS.PIPELINE_RUNS)]
  H[Terraform] -.-> B
```

## What's inside

| Area | What it demonstrates |
|---|---|
| `ingestion/` | Idempotent download → gzip/JSON validation → S3 upload with Hive-style partitions; late/missing-file handling |
| `airflow/dags/` | Hourly DAG, retries with backoff, Slack alert on failure, backfills, dbt in the DAG |
| `snowflake/` | Warehouse (X-Small, 60s auto-suspend), **resource monitor**, storage integration, external stage, optional Snowpipe, cost views |
| `dbt/` | Staging (VARIANT flattening, dedupe), incremental `merge` models with lookback window, star schema, SCD2 snapshot, generic + singular tests, source freshness |
| `terraform/` | S3 (encrypted, private, lifecycle expiry), least-privilege IAM, Snowflake trust role, optional S3→SQS for Snowpipe, AWS budget alert |
| Data quality | dbt tests + S3↔Snowflake row-count reconciliation logged to `OPS.PIPELINE_RUNS` |
| `.github/workflows/` | CI (ruff, pytest, terraform validate, dbt parse, optional dbt build in a throwaway schema) + a serverless hourly pipeline |
| `dashboard/` | Streamlit app over the marts |

## Repo layout

```
.
├── airflow/dags/gh_archive_hourly.py
├── ingestion/            # gharchive.py, pipeline.py, snowflake_utils.py, config.py
├── scripts/              # bootstrap_snowflake.py, run_pipeline.py (backfill / Actions runner)
├── snowflake/            # 01..04 SQL + cost views
├── dbt/                  # models, snapshots, tests, profiles.yml
├── terraform/
├── dashboard/            # Streamlit app + Dockerfile
├── tests/
├── docker-compose.yml    # Postgres + Airflow + dashboard
├── .env / .env.example   # configuration (see below)
└── Makefile
```

## Configuration: the `.env` files

* `.env.example` — documented template, safe to commit.
* `.env` — your local copy that Docker Compose, the scripts and dbt read. **It ships with placeholder values; fill it in. It is in `.gitignore`: never commit real credentials.** If you push this repo to GitHub, `.env` stays local; use GitHub *secrets* for CI (see [Hosting](#hosting)).
* `dashboard/.streamlit/secrets.toml.example` — template for Streamlit Cloud secrets.

---

## Run it

### 0. Prerequisites
* An AWS account (free tier) with the AWS CLI configured, Terraform ≥ 1.5
* A Snowflake trial account ([signup.snowflake.com](https://signup.snowflake.com)) on AWS, same region as your bucket if possible
* Docker + Docker Compose, Python 3.11+

> **Free-tier reality check:** Snowflake's trial gives ~30 days and a fixed credit amount; AWS S3 free tier is small and time-limited for new accounts. Terms change, so check them before you start. This project stays cheap by design: X-Small warehouse, 60-second auto-suspend, a hard resource monitor, 30-day S3 expiry, and a 1–2 week data window.

### 1. Local Python env (for scripts and tests)
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q          # unit tests, no cloud needed
```

### 2. Snowflake authentication (key pair recommended)
Newer Snowflake accounts enforce MFA for password logins, which breaks automation. Use a key pair:
```bash
mkdir -p secrets
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out secrets/rsa_key.p8 -nocrypt
openssl rsa -in secrets/rsa_key.p8 -pubout -out secrets/rsa_key.pub
```
In a Snowsight worksheet, create a service user and attach the public key (paste the key body without the BEGIN/END lines):
```sql
USE ROLE ACCOUNTADMIN;
CREATE USER IF NOT EXISTS SVC_LAKEHOUSE TYPE = SERVICE;
ALTER USER SVC_LAKEHOUSE SET RSA_PUBLIC_KEY = 'MIIBIjANBgkqh...';
GRANT ROLE ACCOUNTADMIN TO USER SVC_LAKEHOUSE;  -- only for bootstrap; revoke afterwards (step 4)
```
Then edit `.env`: `SNOWFLAKE_ACCOUNT` (`ORGNAME-ACCOUNTNAME`), `SNOWFLAKE_USER=SVC_LAKEHOUSE`, `DBT_TARGET=keypair`.
(Password auth also works if your account allows it: set `SNOWFLAKE_PASSWORD` and `DBT_TARGET=password`.)

### 3. AWS: Terraform phase 1
```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars    # set a globally unique bucket_name (+ alert_email)
terraform init && terraform apply
terraform output                                # note snowflake_role_arn and pipeline_user
```
Create an access key for the pipeline user and put it into `.env`:
```bash
aws iam create-access-key --user-name gh-lakehouse-pipeline
```
Also set `S3_BUCKET` in `.env`.

### 4. Snowflake bootstrap
```bash
set -a; source .env; set +a                     # load .env into the shell
make bootstrap                                  # warehouse, resource monitor, DB, schemas, RAW + OPS tables
AWS_ROLE_ARN=<snowflake_role_arn from terraform> \
  python scripts/bootstrap_snowflake.py --step integration
```
The last command prints `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID`.

### 5. Terraform phase 2 (let Snowflake assume the role)
Uncomment/add those two values in `terraform/terraform.tfvars`, then:
```bash
cd terraform && terraform apply
```
Verify in Snowflake: `LIST @GH_LAKEHOUSE.RAW.GH_STAGE;` (empty is fine, an error means the trust isn't set up).

Now remove the bootstrap privilege: `REVOKE ROLE ACCOUNTADMIN FROM USER SVC_LAKEHOUSE;` (the service user keeps `LAKEHOUSE_ROLE`, which the bootstrap granted to `SNOWFLAKE_USER`).

### 6. Load a small slice of data (CLI, no Airflow yet)
```bash
set -a; source .env; set +a
python scripts/run_pipeline.py --start 2024-06-01T00 --end 2024-06-01T05   # 6 hours ≈ a few hundred MB
```
Each hour: download → validate → S3 → `COPY INTO` → reconcile (writes `OPS.PIPELINE_RUNS`). Re-running is a no-op.

### 7. dbt
```bash
cd dbt
export DBT_PROFILES_DIR=.
pip install "dbt-snowflake~=1.8.0"      # or run it inside the Airflow container
dbt debug && dbt build                   # models + snapshot + tests
dbt source freshness
```
Creates `ANALYTICS_STAGING`, `ANALYTICS_MARTS`, `ANALYTICS_SNAPSHOTS` (change the prefix with `DBT_SCHEMA`).

### 8. Dashboard
```bash
streamlit run dashboard/app.py          # http://localhost:8501
```

### 9. Airflow (continuous operation)
```bash
docker compose up -d --build
open http://localhost:8080              # login from AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD
```
Unpause `gh_archive_hourly`. It runs hourly: `extract → load → reconcile → dbt_build → dbt_source_freshness`. Backfill a day:
```bash
docker compose exec airflow-scheduler airflow dags backfill gh_archive_hourly -s 2024-06-02 -e 2024-06-03
```
The dashboard is also started by Compose at http://localhost:8501.

### Optional: Snowpipe instead of `COPY`
1. `LOAD_MODE=snowpipe` in `.env`
2. `python scripts/bootstrap_snowflake.py --step snowpipe` → prints the pipe's SQS ARN
3. Put it in `snowflake_sqs_arn` in `terraform.tfvars` and `terraform apply`
4. S3 events now trigger loads; the DAG's `reconcile` task polls until the rows arrive.

### Optional: cost views
`python scripts/bootstrap_snowflake.py --step cost` creates `OPS.V_CREDITS_DAILY` and `OPS.V_QUERY_COST_BY_TAG` (queries are tagged `gh-lakehouse-pipeline|dbt|dashboard`).

---

## Hosting

Three ways, from cheapest/simplest to most "production-like". Pick based on what you want to show.

### A. Serverless pipeline on GitHub Actions + dashboard on Streamlit Community Cloud (free, no servers)
1. Push the repo to GitHub (`.env` is ignored).
2. *Settings → Secrets and variables → Actions*:
   * **Secrets:** `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, and either `SNOWFLAKE_PRIVATE_KEY` (full PEM text of `rsa_key.p8`) or `SNOWFLAKE_PASSWORD`
   * **Variables:** `S3_BUCKET`, `AWS_DEFAULT_REGION`, and `ENABLE_SCHEDULE=true` to turn on the hourly cron
3. Run *Actions → Scheduled pipeline → Run workflow* once manually to test. It re-processes the last N hours each run, so it self-heals after outages. (GitHub disables scheduled workflows on repos with 60 days of inactivity.)
4. Dashboard: go to [share.streamlit.io](https://share.streamlit.io), create an app from your repo with main file `dashboard/app.py`, and paste the contents of `dashboard/.streamlit/secrets.toml.example` (real values) into *Secrets*. Use a **separate, read-only role/user** for the dashboard.

### B. Everything on one VM with Docker Compose
Airflow needs roughly 2–4 GB RAM, so the tiniest free instances (1 GB) are not enough. Options: an Oracle Cloud "Always Free" Ampere VM (check current limits), a small paid VM, or an AWS EC2 `t3.small` (not free).
```bash
# on the VM
git clone <your-repo> && cd github-activity-lakehouse
cp .env.example .env && nano .env        # real values; put rsa_key.p8 into ./secrets/
docker compose up -d --build
```
Put Caddy or nginx in front for HTTPS, and **do not expose port 8080 publicly** without authentication, an SSH tunnel (`ssh -L 8080:localhost:8080 vm`) is the safest. `restart: unless-stopped` brings the stack back after reboots.

### C. Managed Airflow
Astronomer, MWAA, or Cloud Composer all run the same DAG: copy `airflow/dags` + `ingestion/` + `dbt/`, install `dbt-snowflake` in a virtualenv, and set the same variables as connections/env. This is not free; it's only worth it for an architecture discussion.

### Hosting hygiene
* One Snowflake role per purpose (pipeline/dbt vs read-only dashboard).
* Rotate any key that has ever been pasted into a chat, ticket, or committed file.
* Keep the resource monitor and AWS budget alert on. Check `OPS.V_CREDITS_DAILY` after the first day.

## Teardown
```bash
docker compose down -v
cd terraform && terraform destroy          # empty the bucket first if it has objects: aws s3 rm s3://BUCKET --recursive
```
```sql
USE ROLE ACCOUNTADMIN;
DROP DATABASE IF EXISTS GH_LAKEHOUSE; DROP WAREHOUSE IF EXISTS LAKEHOUSE_WH;
DROP RESOURCE MONITOR IF EXISTS LAKEHOUSE_MONITOR; DROP STORAGE INTEGRATION IF EXISTS GH_S3_INT;
DROP USER IF EXISTS SVC_LAKEHOUSE; DROP ROLE IF EXISTS LAKEHOUSE_ROLE;
```
Before tearing down, take screenshots, record a short demo video, and keep the repo, so the project outlives your trial.

## Design decisions (interview talking points)
* **Idempotency everywhere.** S3 `HEAD` before upload; `COPY INTO` load metadata prevents double-loading; dbt `merge` on `event_id`. Re-running any hour, or the whole DAG, is safe.
* **Late data.** The DAG retries with exponential backoff for up to hours (GH Archive publishes late) and dbt incremental models re-read a 3-hour `loaded_at` lookback.
* **Dedup in staging, not RAW.** RAW is an immutable append-only audit layer; staging dedupes by `event_id` using `loaded_at` ordering.
* **COPY vs Snowpipe.** `COPY` from the pipeline is simpler, synchronous, and lets reconcile run immediately, so it's the default. Snowpipe decouples ingestion from orchestration and suits near-real-time; both are implemented.
* **Terraform covers AWS only; Snowflake objects are plain SQL** run by a bootstrap script. The Snowflake Terraform provider has had breaking changes across versions, and a SQL bootstrap is easier to audit. The storage-integration trust cycle needs a two-phase apply (IAM role → Snowflake integration → trust update).
* **Language data limitation.** GH Archive events only carry a repo language on pull-request payloads, so `dim_repo.primary_language` is populated only for repos with PR activity in your window.
* **Known simplifications.** Dimensions recompute from staging each run (fine at this scale; at larger scale make them incremental). The reconcile query scans a 7-day `loaded_at` window; add clustering on `loaded_at` for bigger volumes.

## Stretch goals
* Near-real-time path: GitHub Events API → Kinesis/Pub/Sub → Snowpipe Streaming
* Clustering / query-profile tuning with before/after benchmarks
* Masking policy + row access policy on an actor column
* GCP variant: GCS → BigQuery external tables/load jobs → dbt-bigquery, then compare cost and speed with Snowflake

## Resume bullets
* Built an idempotent ELT pipeline ingesting GitHub event data into Snowflake via S3, orchestrated with Airflow and modeled with dbt (incremental merge models, SCD2 snapshot, 20+ tests).
* Provisioned AWS infrastructure (private encrypted S3, least-privilege IAM, budget alerts) with Terraform and enforced warehouse cost controls with Snowflake resource monitors.
* Implemented source-to-warehouse row-count reconciliation, run logging, Slack alerting, and GitHub Actions CI/CD (lint, unit tests, Terraform validate, dbt build in ephemeral schemas).
