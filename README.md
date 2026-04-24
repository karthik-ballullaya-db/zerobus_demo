# Databricks Zerobus — End-to-End Demo

Live demo of **Zerobus Ingest** (GA Feb 2026): a serverless push API that streams
directly into Unity Catalog Delta tables — no Kafka, no Kinesis, no Connect
cluster. The simulator runs from your laptop over gRPC.

Target workspace: **`e2-demo-west`** (profile in `~/.databrickscfg`).

```
[laptop: sensor_simulator.py] --gRPC--> [Zerobus] --> bronze: sensor_readings
                                                           |
                                         Lakeflow Declarative Pipeline
                                             |                   |
                                  silver: _clean       gold: _minute_agg, _anomalies
                                                           |
                                                Lakeview dashboard + SQL
```

## Documentation

| Doc | Read when |
|-----|-----------|
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | You want to understand how the pieces fit together, the data model, and why each component exists. |
| [`docs/SETUP.md`](docs/SETUP.md) | First-time install — prerequisites, step-by-step with expected output, verification, cleanup. |
| [`docs/DEMO_GUIDE.md`](docs/DEMO_GUIDE.md) | Running the demo live — pre-show checklist, act-by-act talk track, objection prep, reset between demos. |
| [`docs/TROUBLESHOOTING.md`](docs/TROUBLESHOOTING.md) | Something broke. Errors grouped setup → auth → ingest → pipeline → dashboard. |

## Layout

| Path | Purpose |
|------|---------|
| `setup/` | Catalog, table, service principal, grants |
| `simulator/` | Local Python generator using `databricks-zerobus-ingest-sdk` |
| `pipeline/` | Lakeflow Declarative Pipeline (silver + gold) |
| `dashboard/` | Lakeview dashboard definition |
| `queries/` | Copy-pasteable SQL for live-demo moments |
| `docs/` | Architecture, setup, demo guide, troubleshooting |

## One-time setup

```bash
source setup/00_env.sh                           # sets DATABRICKS_PROFILE=e2-demo-west and names

# 1. catalog + bronze table (runs the SQL file via the Statement Execution API)
bash setup/01_create_catalog_table.sh
# (or paste setup/01_create_catalog_table.sql into the SQL editor,
#  after replacing ${ZB_CATALOG}/${ZB_SCHEMA}/${ZB_TABLE} with real values)

# 2. service principal + OAuth secret -> writes .env
bash setup/02_create_service_principal.sh

# 3. grants (uses the SP id from .env)
bash setup/03_grant_permissions.sh

# 4. deploy the declarative pipeline
bash pipeline/deploy.sh
# then start it from the Lakeflow UI (or CLI: databricks pipelines start-update <id>)

# 5. deploy the Lakeview dashboard
bash dashboard/deploy.sh
```

## Simulator — local laptop

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r simulator/requirements.txt

# default: 100 events/s, single process, infinite, 1% ALERTs
python simulator/sensor_simulator.py

# demo-friendly, short burst with loud anomalies
python simulator/sensor_simulator.py --rate 200 --duration 90 --anomaly-rate 0.15

# high-throughput: 15k events/s across 4 producer processes
python simulator/sensor_simulator.py --rate 15000 --workers 4 --duration 120
```

The script loads `.env` from the repo root (written by `setup/02_create_service_principal.sh`).

**`--workers N`** runs N parallel producer processes (each with its own Zerobus
stream) and divides the aggregate `--rate` across them. Single-threaded Python
tops out in the low thousands/s because of SDK-side work; splitting across
processes is how we reach 10k+ events/s. Tune `N` to your physical core count
— more workers than cores hurts throughput.

**`--flush-interval S`** (default `2.0`) sets how often a background daemon
thread inside each worker calls `stream.flush()`. `flush()` is what makes the
buffered records visible in the Delta table; without it, `ingest_record_nowait`
can sit in the SDK's queue for over a minute. The timer thread keeps the hot
producer loop unblocked while bounding data freshness to roughly `flush-interval
+ 1s`. Set to `0` to disable background flushing (max throughput, unbounded
freshness — records only flush at shutdown). Lower values give fresher data at
a small throughput cost.

## Live demo flow (~6 minutes)

1. **Open SQL editor**, run `queries/01_freshness.sql` — `rows_total = 0`. Set the stage:
   "no message bus, nothing streaming yet."
2. **Start simulator locally** from a terminal the customer can see:
   ```
   python simulator/sensor_simulator.py --rate 150 --duration 120
   ```
   Narrate the laptop → Unity Catalog path. No cluster, no broker.
3. **Re-run `01_freshness.sql`** every ~10s. Counters climb, `seconds_since_last_row` stays
   < 5s, `e2e_latency_p95_s` stays under ~5s — **this is the story**.
4. **Open the Lakeview dashboard** (`/Workspace/Shared/zerobus_demo/Zerobus IoT Demo`).
   Counters, throughput, per-minute trends all live.
5. **Trigger anomalies**: Ctrl-C the simulator, restart with:
   ```
   python simulator/sensor_simulator.py --rate 150 --anomaly-rate 0.25
   ```
   Run `queries/04_anomalies.sql` — gold anomaly rows appear within ~seconds of the spike
   (bronze -> silver -> gold all continuous).
6. **Wrap**: run `queries/02_throughput.sql` for the totals. Point out that this whole path
   is one SDK call + one declarative pipeline — the customer's code stays on their edge.

## Cleanup

```bash
# Stop the simulator first (Ctrl-C), then:
databricks pipelines list-pipelines --profile e2-demo-west | grep zerobus_iot_demo
databricks pipelines delete <pipeline_id> --profile e2-demo-west

# drop data
databricks api post /api/2.0/sql/statements --profile e2-demo-west --json '{
  "warehouse_id":"<wh>", "statement":"DROP CATALOG zerobus_demo CASCADE"
}'

# delete SP (id is in .env as ZB_SP_ID)
databricks service-principals delete "$ZB_SP_ID" --profile e2-demo-west
rm .env
```

## Talk-track cheat sheet

| Moment | Point to make |
|--------|----------------|
| Simulator starts | No Kafka / Kinesis / Connect cluster. Just SDK + OAuth. |
| Freshness query | Single-digit seconds end-to-end, from laptop to UC. |
| Dashboard | Same Delta table is queryable immediately by any UC-aware tool. |
| Anomaly flip | Bronze, silver, gold are a continuous declarative pipeline — no glue code. |
| Cleanup | Zerobus is billed as Lakeflow Jobs Serverless — scales to zero. |
