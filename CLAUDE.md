# CLAUDE.md

Guidance for Claude Code when working in this repo. Humans should read `README.md`
and `docs/` first — this file is for the agent.

## What this project is

End-to-end live demo of **Zerobus Ingest** (Databricks serverless push API, GA
Feb 2026). A laptop-run Python simulator pushes synthetic IoT sensor readings
over gRPC directly into a Unity Catalog Delta bronze table — no Kafka, no
Kinesis, no Connect cluster. A Lakeflow Declarative Pipeline produces silver and
gold tables, and a Lakeview dashboard + SQL queries are used during the demo.

Primary audience of the repo is a Databricks SA running the demo live.

## Authoritative docs

Before changing anything non-trivial, read the relevant doc:

- `docs/ARCHITECTURE.md` — data flow, schema, component responsibilities, non-goals.
- `docs/SETUP.md` — step-by-step setup with expected output and verification.
- `docs/DEMO_GUIDE.md` — presenter talk track; changes to the flow must stay in sync.
- `docs/TROUBLESHOOTING.md` — known failure modes (auth, ingest, pipeline, dashboard).

When you change behavior, update the affected doc in the same change.

## Environment and config

- Target workspace: `e2-demo-west` (profile in `~/.databrickscfg`). All
  `databricks` CLI calls must pass `--profile $DATABRICKS_PROFILE`.
- Source `setup/00_env.sh` before running any setup script — it exports
  `DATABRICKS_PROFILE`, `ZB_CATALOG`, `ZB_SCHEMA`, `ZB_TABLE`, `ZB_FQN`,
  `ZB_SP_DISPLAY_NAME`, `ZB_WAREHOUSE_NAME`. Current defaults:
  `karthik_auto_validator_1.iot.sensor_readings`, SP `zerobus-demo-sp`,
  warehouse `Shared endpoint`.
- Simulator secrets live in `.env` at repo root (gitignored). Written by
  `setup/02_create_service_principal.sh`; `.env.example` documents the keys:
  `DATABRICKS_HOST`, `ZB_CLIENT_ID`, `ZB_CLIENT_SECRET`, `ZB_TABLE_FQN`.
- Python venv is `.venv/` at repo root. Simulator deps in
  `simulator/requirements.txt` (key one: `databricks-zerobus-ingest-sdk`).

## Repo layout (and who owns what)

| Path | Purpose | Notes for edits |
|------|---------|-----------------|
| `setup/` | Catalog/table DDL, SP + OAuth, grants | Scripts must be idempotent |
| `simulator/sensor_simulator.py` | Local gRPC producer | Single file, no helper modules |
| `pipeline/sensor_pipeline.py` | `@dlt.table` × 3 (silver + 2 gold) | Serverless continuous |
| `pipeline/pipeline.json` | Lakeflow pipeline create spec | `continuous: true`, `serverless: true` |
| `dashboard/iot_sensors.lvdash.json` | Lakeview dashboard definition | Hand-authored JSON |
| `queries/` | Demo SQL, one file per talk-track moment | Keep fast — last 5–30 min only |
| `docs/` | Architecture, setup, demo guide, troubleshooting | Update alongside code |

## Schema invariants — don't drift

Zerobus **has no schema evolution on ingest**. The bronze schema, the simulator
record dict, and the pipeline casts must match exactly. Column order + types
pinned in `setup/01_create_catalog_table.sql` are source of truth.

Columns: `device_id STRING`, `site STRING`, `sensor_type STRING`,
`reading_value DOUBLE`, `unit STRING`, `status STRING`, `event_time` (DOUBLE
epoch seconds as written by the simulator; silver casts to TIMESTAMP).

If you add a column, update in this order: bronze DDL → simulator `make_reading`
→ silver `sensor_readings_clean` projection → dashboard datasets → docs.

Sensor set and thresholds are duplicated in two places (intentionally, to keep
each file self-contained): `simulator/sensor_simulator.py:SENSORS` and
`pipeline/sensor_pipeline.py:SENSOR_THRESHOLDS`. Keep them in sync.

## Conventions

- Bash setup scripts: idempotent (reuse-if-exists, create-if-missing), fail fast
  on missing env vars, print what they did.
- Python: no frameworks beyond the SDK and `python-dotenv` in the simulator; no
  shared helper modules across `simulator/` and `pipeline/`.
- SQL in `queries/` is copy-paste-friendly for the SQL editor — no templating,
  bounded time ranges, runs fast on a serverless warehouse.
- The simulator uses `ingest_record_nowait` (at-least-once) — this is
  intentional per `docs/ARCHITECTURE.md` "Non-goals". Don't switch to sync
  `ingest_record` without asking.
- The simulator calls `stream.flush()` on a **time-based cadence from a
  background daemon thread** per worker (default every 2 s, via
  `--flush-interval`). This is intentional: mid-loop flushes consumed 76% of
  runtime in profiling (`flush()` is a blocking network call), and
  shutdown-only flushing left records invisible for over a minute. The
  threaded design decouples flush cadence from record cadence. Don't move
  `flush()` back into the producer loop. `--flush-interval 0` disables
  periodic flushing (max throughput, bad freshness — useful only for
  benchmarking).
- High throughput is achieved via `--workers N` (multi-processing), not
  threading — each worker is its own process with its own Zerobus stream.
  Tune `N` to physical cores; more hurts. 15k events/s has been measured
  with 4 workers.

## Things to avoid

- Don't add Kafka, Kinesis, Structured Streaming jobs, or Connect clusters — the
  whole point of the demo is that none of those are needed.
- Don't move the simulator into a notebook. It must run on the laptop during the
  demo so the "push from anywhere" story is visible.
- Don't add schema evolution, CDC consumers, or late-arrival handling beyond the
  existing 2-minute watermark — listed as explicit non-goals.
- Don't hardcode workspace-specific identifiers in new code — read from
  `setup/00_env.sh` exports or `.env`. Note: `sensor_simulator.py` and
  `sensor_pipeline.py` currently contain some hardcoded values (the Zerobus
  endpoint host, workspace URL, and bronze FQN) — preserve those if editing
  nearby but don't add more.

## Running things (quick reference)

```bash
source setup/00_env.sh
bash setup/01_create_catalog_table.sh
bash setup/02_create_service_principal.sh     # writes .env
bash setup/03_grant_permissions.sh
bash pipeline/deploy.sh                       # then start from Lakeflow UI
bash dashboard/deploy.sh

# simulator
source .venv/bin/activate
pip install -r simulator/requirements.txt
python simulator/sensor_simulator.py --rate 150 --duration 120 --anomaly-rate 0.15

# high throughput
python simulator/sensor_simulator.py --rate 15000 --workers 4 --duration 120
```

## When in doubt

Ask before: dropping the catalog, deleting the SP, force-pushing, or changing
the bronze schema. These either cost a demo reset or require re-deploying the
pipeline.
