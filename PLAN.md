# Audit Analytics — Portfolio Project Plan

A senior-level data engineering portfolio project. It ingests SOC 2 audit events
from a serverless Postgres source, models them into an analytics warehouse, and
serves insight — using an industry-standard, production-shaped stack.

This is a **reference analytics pipeline**, deliberately separate from the AppKB
product (whose operational audit shipping is a different problem). It reuses the
*same data domain* — the `audit_events` table — but solves the analytics workload
the product does not.

---

## 1. Goals

- Demonstrate an **end-to-end** pipeline: extract → land → transform → serve.
- Show **senior-level** practices: medallion architecture, dimensional modeling,
  incremental + idempotent loads, data contracts, testing, CI/CD, observability,
  and cost/lifecycle awareness.
- Be **fully reproducible**: `git clone` → `docker compose up` → working pipeline,
  with zero real data and zero secrets in the repo.
- Be a **story for interviews**, backed by documented architecture decisions.

Non-goals (explicitly out of scope):

- No Spark/Databricks here. Spark is reserved for a separate scale exercise where
  the data is genuinely large. This project uses DuckDB to demonstrate that the
  right tool is matched to the problem.
- No real AppKB data. The repo ships a synthetic generator only.

---

## 2. Stack

| Layer | Choice | Rationale |
|---|---|---|
| Orchestration | **Dagster** | Asset-centric, first-class `dagster-dbt` + `dagster-duckdb`, local UI for lineage. Modern, increasingly asked-for. |
| Source DB | **Neon** (serverless Postgres) | Free tier, real Postgres, realistic "production source." |
| Warehouse / compute | **DuckDB** | Embedded OLAP, zero-cost, fast on single node, runs anywhere. Cloud path is MotherDuck. |
| Transformation | **dbt** (`dbt-duckdb`) | The de-facto standard for SQL transforms; adds tests, docs, lineage. Orchestrated *by* Dagster. |
| Landing / storage | **Parquet** files (local `data/`; optional **Cloudflare R2**) | Columnar, partitionable, cheap; teaches object-storage mindset. |
| Serving | **Streamlit** | Quick dashboard over the gold layer. |
| Seed data | **Faker** generator (Python) | Reproducible synthetic events mirroring the real `audit_events` schema. |
| Reproducibility | **Docker Compose** | One-command local environment (Dagster + local Postgres for offline dev). |
| CI/CD | **GitHub Actions** | Lint, unit tests, dbt build dry-run, Dagster asset checks on PR. |
| Language | **Python** + **SQL** | Python for extract/orchestration/quality; SQL for transforms. |

### Why DuckDB (and not Snowflake/BigQuery)

The dataset is millions of rows, not terabytes. DuckDB is free, embedded, and
faster than a small distributed cluster at this scale. The decision is documented
as an ADR — *knowing when not to pay for a cloud warehouse is a senior signal*.

### Why dbt inside Dagster (and not raw SQL in Dagster assets)

dbt is the dominant transform tool in job postings, and Dagster's `dagster-dbt`
integration turns each dbt model into a first-class asset (lineage, freshness,
asset checks for free). This is the canonical modern pairing.

---

## 3. Architecture

```mermaid
flowchart LR
    subgraph SRC["Source (Neon / Postgres)"]
        AE["audit_events<br/>(append-only, event_id PK)"]
    end

    subgraph DAG["Dagster"]
        EX["Extract asset<br/>incremental, watermark on created_at"]
        DB["dagster-dbt<br/>(runs dbt models as assets)"]
    end

    subgraph LAND["Landing (Parquet)"]
        BZ["bronze/ (raw, partitioned by month)"]
    end

    subgraph WH["DuckDB (warehouse)"]
        BR["bronze.* (raw load)"]
        SI["silver.* (deduped, typed)"]
        GO["gold.* (facts + dims)"]
    end

    subgraph SERVE["Serving"]
        ST["Streamlit dashboard"]
    end

    AE -->|"psycopg3 read (incremental)"| EX
    EX -->|"write Parquet"| BZ
    BZ -->|"dagster-duckdb IO manager"| BR
    BR --> SI --> GO
    DB -. orchestrates .-> SI
    DB -. orchestrates .-> GO
    GO -->|"SQL"| ST
```

**Data flow (ELT):**

1. **Extract** — a Dagster asset reads new rows from Neon `audit_events` using a
   high-watermark (`created_at > last_extracted`), writes raw Parquet to bronze,
   partitioned by `year/month`.
2. **Load** — the `dagster-duckdb` IO manager loads bronze Parquet into DuckDB.
3. **Transform** — dbt (orchestrated by Dagster) models raw → silver → gold.
4. **Serve** — Streamlit queries gold for analytics.

> Note the explicit ELT split: dbt never reads Neon. Extraction lands in DuckDB
> first; dbt transforms *inside* DuckDB. This is the correct modern shape.

---

## 4. Data model

### Source schema (mirrors AppKB `audit_events`)

| Column | Type | Notes |
|---|---|---|
| `event_id` | `uuid` | Primary key — the idempotency key |
| `organization_id` | `text` | Tenant anchor |
| `actor_id` | `text` | Who performed the action |
| `action` | `text` | Event type (see `event-enum.ts`) |
| `resource_type` | `text` | What was acted on |
| `resource_id` | `text` | Which specific resource |
| `result` | `text` | e.g. `SUCCESS` / `FAILURE` |
| `ip_address` | `text` | nullable |
| `user_agent` | `text` | nullable |
| `request_id` | `text` | nullable |
| `metadata` | `jsonb` | Free-form context (before/after, reason, …) |
| `created_at` | `timestamptz` | Event time — the watermark column |

### Medallion layers

- **Bronze** — raw, exactly as extracted, partitioned by month. Immutable.
- **Silver** — deduped on `event_id`, typed, nulls handled, `metadata` flattened
  where stable. The "clean" layer.
- **Gold** — dimensional model for analytics.

### Gold: dimensional model (star schema)

| Table | Grain | Notes |
|---|---|---|
| `fact_audit_event` | one event | FK to all dims + measures (count) |
| `dim_date` | one day | calendar dim (date, week, month, quarter, year) |
| `dim_actor` | one actor (`actor_id`) | latest-known attributes *derived from events* |
| `dim_organization` | one org | latest-known attributes |
| `dim_resource` | one resource | `resource_type` + `resource_id` |
| `dim_action` | one `action` | action name, category (auth/rbac/data/lifecycle) |

> **Realistic modeling note:** the source is events only — there are no separate
> user/org tables. Dimensions are therefore *derived from events* (latest-known
> attributes). Document this limitation explicitly; it is a common real-world
> situation and a good interview talking point.

### Example gold analytics (the "why" of the warehouse)

- Daily event volume by org and action.
- Failed-login rate and login spikes (anomaly signal).
- MFA/SSO adoption trend (from `metadata`).
- Who-accessed-what (actor × resource activity).
- Privilege-change audit (role assignment/revocation events).

---

## 5. Repository layout

```
audit-analytics/
├── README.md                 # overview + architecture diagram + quickstart
├── PLAN.md                   # this file
├── Makefile                  # one-word commands: make up, make seed, make test
├── docker-compose.yml        # Dagster + local Postgres (offline dev)
├── .env.example              # all env vars, no real values
├── .gitignore
├── docs/
│   └── adr/                  # architecture decision records
│       ├── 0001-duckdb-over-cloud-warehouse.md
│       ├── 0002-dagster-plus-dbt.md
│       ├── 0003-incremental-extraction-strategy.md
│       └── 0004-medallion-and-dimensional-model.md
├── src/
│   ├── dagster_project/
│   │   ├── assets/
│   │   │   ├── extract.py    # Neon -> bronze Parquet (incremental)
│   │   │   └── dbt_assets.py # dbt integration
│   │   ├── resources.py      # DuckDBResource, Neon client, IO managers
│   │   ├── jobs.py
│   │   ├── schedules.py
│   │   ├── partitions.py     # daily/monthly partitioning + watermark
│   │   └── definitions.py
│   ├── dbt/
│   │   ├── dbt_project.yml
│   │   ├── models/
│   │   │   ├── bronze/       # views over raw
│   │   │   ├── silver/       # dedup + clean
│   │   │   └── gold/         # fact + dims + marts
│   │   ├── tests/            # dbt tests (uniqueness, not_null, relationships)
│   │   └── macros/
│   ├── ingest/
│   │   ├── schema.sql        # creates audit_events in the source DB
│   │   └── generate.py       # Faker: N synthetic events with realistic skew
│   └── dashboard/
│       └── app.py            # Streamlit over gold
└── tests/
    ├── unit/                 # extractor, watermark, idempotency
    └── integration/          # end-to-end: seed -> materialize -> assert
```

---

## 6. What makes this senior-level

Concretely, these are the practices that lift it beyond a tutorial:

1. **Incremental + idempotent extraction** — high-watermark on `created_at`, dedup
   on `event_id`, and a documented backfill/re-run strategy (delete-and-reload a
   partition, or re-run an idempotent merge).
2. **Data contracts** — Pydantic/JSON-Schema validation of the extract shape so a
   source schema change fails loudly at the boundary, not silently downstream.
3. **Partitioning** — bronze Parquet partitioned by `year/month`; documented
   pruning strategy.
4. **Dimensional modeling** — a real star schema with grain statements, not
   "a table that looks like the CSV."
5. **Testing at three levels** — Python unit tests, dbt data tests (uniqueness,
   not-null, referential integrity), and Dagster asset checks / freshness
   policies.
6. **Observability** — asset lineage (free from Dagster+dbt), freshness policies,
   run logging; a README screenshot of the asset graph.
7. **CI/CD** — GitHub Actions runs lint + tests + a dbt build against a clean
   DuckDB on every PR.
8. **Architecture decision records** — the *why* behind each tool choice, written
   down.
9. **Cost & lifecycle awareness** — DuckDB/MotherDuck over a paid warehouse,
   Parquet landing, and a documented retention/partition-expiry plan.
10. **Secrets & config hygiene** — env vars only, `.env.example` committed, real
    values gitignored; synthetic data only.

---

## 7. Milestones (build order)

Each milestone is shippable on its own and ends with a working state.

### M1 — Skeleton + synthetic source
- Repo scaffold, `docker-compose` (Dagster + local Postgres), `.env.example`,
  `Makefile`.
- `schema.sql` + `generate.py`: Faker generator producing realistic, *skewed*
  events (orgs have uneven activity; login failures cluster; some metadata fields
  only sometimes present).
- **Done when:** `make seed` populates a local Postgres with ~1M rows and a smoke
  query returns counts by action.

### M2 — Incremental extractor
- Dagster asset reading Neon/local-Postgres with a `created_at` watermark into
  bronze Parquet partitioned by month.
- Idempotent re-runs; watermark persisted (state table or Dagster partition).
- **Done when:** running twice with no new data produces no duplicate bronze
  files; adding rows and re-running ingests only the new ones.

### M3 — dbt bronze → silver → gold
- `dagster-dbt` + `dbt-duckdb` wired in.
- Silver dedup/clean; gold star schema (fact + dims); a couple of gold marts.
- dbt tests for uniqueness, not-null, referential integrity.
- **Done when:** `dagster dev` shows the full asset graph with lineage; `dbt
  test` passes; gold answers the analytics questions in §4.

### M4 — Quality, tests, CI
- Pydantic contract at the extract boundary.
- Python unit tests + integration test (seed → materialize → assert).
- GitHub Actions: lint, unit tests, dbt build on clean DuckDB.
- **Done when:** a PR that breaks a contract or a dbt test fails CI.

### M5 — Serving + observability
- Streamlit dashboard over gold (2–3 pages: activity, security posture, access
  audit).
- Freshness policies + asset checks; README with architecture diagram + asset
  graph screenshot.
- **Done when:** a reviewer clones and runs the whole thing end-to-end from the
  README, dashboard renders.

### M6 (optional, stretch) — "production" scheduling + scale
- Deploy: GitHub Actions cron (or Dagster Cloud Serverless free tier) running the
  job on a schedule against Neon + DuckDB/MotherDuck.
- Faker scaled to ~10–50M rows to prove the incremental + DuckDB design holds up.
- Retention/lifecycle: partition expiry + archival to R2.

---

## 8. Deployment & scheduling (cost)

For a portfolio, "production" = runs on a schedule in the cloud, observably.
Recommended path, cheapest first:

| Approach | Cost | Notes |
|---|---|---|
| **Local `dagster dev`** (Docker Compose) | $0 | Full UI + lineage for the README demo. |
| **GitHub Actions cron** running the Dagster job | $0 | Real scheduled runs on free public-repo minutes. |
| **Dagster Cloud Serverless** free tier | $0 (small) | The actual orchestrator, hosted. Best "real" story; mind free-tier limits. |
| **Neon** free tier (source) | $0 | Real serverless Postgres. |
| **DuckDB on the runner** or **MotherDuck** free tier | $0 | Warehouse. |
| **Cloudflare R2** (10 GB, no egress) | $0 | Object storage for bronze if you want cloud landing. |

Avoid for this project: managed Airflow (MWAA/Composer, ~$40–100+/mo minimum),
Snowflake (paid after trial). The plan's ADR `0001` documents this cost reasoning.

---

## 9. Risks & mitigations

| Risk | Mitigation |
|---|---|
| Scope creep (Spark, streaming, ML) | Explicit non-goals in §1; Spark is a separate future project. |
| dbt + Dagster integration friction | Use the pinned `dagster-dbt` + `dbt-duckdb` combo; M3 is isolated to this. |
| DuckDB limits (single-node, no concurrency) | Fine at portfolio scale; ADR documents the graduation path to MotherDuck/BigQuery. |
| Synthetic data looks fake | Faker with realistic *skew* (uneven orgs, clustered failures, sparse metadata) so gold answers look plausible. |
| Free-tier drift (Neon/Dagster limits) | Local Docker Postgres as the always-works fallback; cloud tiers are optional enhancements. |

---

## 10. Definition of done

A hiring manager can:

1. `git clone` and run `make up` (or `docker compose up`) with no account.
2. `make seed` → generate synthetic data.
3. Materialize the full Dagster asset graph and see lineage.
4. Run `make test` and see unit + dbt + integration tests pass.
5. Open the Streamlit dashboard and see plausible analytics.
6. Read ADRs explaining *why* each tool was chosen.

---

## Next steps

M1 is the entry point. Recommended first move: scaffold the repo + Docker Compose,
then build the Faker generator against the `audit_events` schema in §4. I can
guide you step-by-step through each milestone — you write the code, I review and
course-correct.
