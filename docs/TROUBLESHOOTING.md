# Troubleshooting

Ordered roughly by where you'd hit the problem: setup → auth → ingest → pipeline → dashboard.

## Setup

### `databricks: command not found`
Install the modern CLI (v0.218+). `brew install databricks`. The legacy
`pip install databricks-cli` is deprecated and won't have `service-principals`,
`pipelines`, `lakeview`, etc.

### `jq: command not found`
`brew install jq`. All the shell helpers use it for JSON parsing.

### `00_env.sh` shows the wrong catalog/profile/etc.
You've already set those vars in your shell. Either `unset ZB_CATALOG` (etc.)
and re-source, or override inline: `ZB_CATALOG=my_cat source setup/00_env.sh`.

### Non-default catalog/schema names
If you change `ZB_CATALOG`/`ZB_SCHEMA`/`ZB_TABLE` in `setup/00_env.sh`, these
files still reference the defaults and need updating:

- `setup/01_create_catalog_table.sql`
- `setup/03_grant_permissions.sql`
- `pipeline/sensor_pipeline.py` (the `BRONZE` constant)
- `pipeline/pipeline.json` (`catalog` + `target`)
- `dashboard/iot_sensors.lvdash.json`
- `queries/*.sql`

One-liner to rename everything:
```bash
OLD=zerobus_demo.iot
NEW="${ZB_CATALOG}.${ZB_SCHEMA}"
grep -rl "$OLD" setup/ pipeline/ dashboard/ queries/ \
  | xargs sed -i '' "s|$OLD|$NEW|g"

# pipeline.json splits catalog/target — fix separately:
sed -i '' "s|\"catalog\": \"zerobus_demo\"|\"catalog\": \"${ZB_CATALOG}\"|" pipeline/pipeline.json
sed -i '' "s|\"target\": \"iot\"|\"target\": \"${ZB_SCHEMA}\"|" pipeline/pipeline.json
```

### `CREATE CATALOG` fails with permission denied
Your user doesn't have `CREATE CATALOG` on the metastore. Options:
1. Ask a workspace admin to create `zerobus_demo` and grant you `MANAGE`.
2. Use an existing catalog you have rights on — update `ZB_CATALOG` and
   apply the rename one-liner above.

## Auth & service principal

### `02_create_service_principal.sh`: `permission denied` on SP create
You don't have workspace admin rights. Two options:
1. Have an admin create a SP named `zerobus-demo-sp` and add you as a manager,
   then re-run the script — it'll reuse it.
2. Reuse any SP you already have: edit `.env` manually with that SP's
   `applicationId` as `ZB_CLIENT_ID` and a freshly minted secret.

### Secret value is empty in `.env`
The CLI response shape may vary between versions. Check:
```bash
databricks service-principal-secrets create $ZB_SP_ID --profile e2-demo-west --output json
```
Look for the `secret` field (or `value` in older CLIs). If it's under a
different key, edit `02_create_service_principal.sh` line that reads
`.secret` accordingly.

### Simulator: `PERMISSION_DENIED: user does not have MODIFY on table`
Grants didn't apply, or applied to the wrong principal. Check:
```bash
databricks grants get table $ZB_FQN --profile e2-demo-west
```
The grantee should be the `applicationId` (UUID), not the SP's integer id.
Re-run `setup/03_grant_permissions.sh`.

### Simulator: `UNAUTHENTICATED` / `invalid_client`
The OAuth secret is stale or mistyped. Re-run
`setup/02_create_service_principal.sh` — it mints a fresh secret.

## Simulator

### `ImportError: databricks.zerobus.ingest.api.v1`
Venv isn't active or SDK not installed:
```bash
source .venv/bin/activate
pip install -r simulator/requirements.txt
```

### `AttributeError: type object 'ZerobusClient' has no attribute 'create_stream'`
The GA SDK's entrypoint may differ slightly by version. Check the installed
version and its public API:
```bash
python -c "import databricks.zerobus.ingest.api.v1 as z; print(dir(z))"
```
Adjust the import and `create_stream` call in `simulator/sensor_simulator.py`
to match. The kwargs (`host`, `client_id`, `client_secret`, `table`) are the
stable contract.

### Simulator runs but no rows in bronze
1. Is the simulator's `ZB_TABLE_FQN` matching the actual table?
   ```bash
   grep ZB_TABLE_FQN .env
   databricks tables get "$(grep ZB_TABLE_FQN .env | cut -d= -f2)" --profile e2-demo-west
   ```
2. Are events silently dropping? Add a quick verbose-mode print of the first
   record in `make_reading`.
3. Check the SP still has `MODIFY` (see grants check above).

### Throughput lower than `--rate` target
Single-process Python tops out in the low thousands/s. Use `--workers N` to
spawn N parallel producer processes; each gets its own Zerobus stream and
handles `rate/N` events/s. Rule of thumb: match `N` to physical CPU cores —
more workers than cores thrashes and *lowers* throughput. 15k/s is reachable
with 4 workers on a modern laptop.

If a single worker is slower than expected, the bottleneck is usually one of:
- **Flush cadence too aggressive**. `flush()` is a blocking network round-trip
  that scales with buffered batch size. The default `--flush-interval 2.0`
  is a good balance. If you set it very low (e.g. 0.2s) throughput will drop
  noticeably; if you set it to `0` it goes away entirely but data freshness
  collapses — see the next entry.
- **Network latency to the workspace**. Laptop → us-west ~20 ms is fine;
  hotel wifi may cap you.
- **Laptop CPU saturation**. Watch `top` — if each worker is near 100% CPU,
  you're at the producer-side ceiling. If they're low-utilization, the SDK is
  backpressuring; profile with `python3 -m cProfile -o prof.out simulator/sensor_simulator.py --rate 5000 --duration 30 --workers 1 --flush-interval 0`
  and inspect with `python3 -c "import pstats; pstats.Stats('prof.out').sort_stats('tottime').print_stats(25)"`.

### `seconds_since_last_row` stays tens of seconds or minutes behind
Records are enqueued by `ingest_record_nowait` but only become queryable after
`flush()`. The simulator flushes every `--flush-interval` seconds from a
background daemon thread (default 2 s). If freshness is much worse than that:
- You passed `--flush-interval 0`, which disables periodic flushing entirely
  — records will only flush at shutdown. Drop that flag, or set a small value
  like `1.0`.
- The background flush thread is hitting errors. Look for
  `[wN] background flush error: ...` lines in the simulator output — most
  commonly an auth or network issue that also blocks the foreground flush.
- The pipeline is lagging, not Zerobus. Check the Lakeflow UI for the
  `zerobus_iot_demo` pipeline — if silver/gold are backed up, the bronze rows
  are landing fine but the trend/anomaly dashboards will look stale.

## Declarative pipeline

### Pipeline fails: `Path does not exist: /Workspace/Shared/zerobus_demo/sensor_pipeline.py`
`pipeline/deploy.sh` failed to upload. Run it again, or upload manually:
```bash
databricks workspace mkdirs /Workspace/Shared/zerobus_demo --profile e2-demo-west
databricks workspace import /Workspace/Shared/zerobus_demo/sensor_pipeline.py \
  --file pipeline/sensor_pipeline.py --language PYTHON --format SOURCE --overwrite \
  --profile e2-demo-west
```

### Pipeline fails: `Table zerobus_demo.iot.sensor_readings not found`
Bronze table wasn't created. Re-run `setup/01_create_catalog_table.sql`.

### Pipeline fails: `Delta source requires ChangeDataFeed` or similar
The bronze table was created without CDF. Run:
```sql
ALTER TABLE zerobus_demo.iot.sensor_readings
SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
```
Or drop & recreate using `setup/01_create_catalog_table.sql` (it sets CDF).

### Gold tables stay empty but silver has rows
The watermark may not have advanced yet. Silver uses a 2-minute watermark;
first minute-agg row lands ~1 minute after the pipeline catches its first
event. Wait ~2 min after starting the simulator.

### `dlt.readStream("sensor_readings_clean")` errors with "not a table"
LDP scopes `dlt.readStream` within the pipeline's live schema. If you see
this, confirm all three `@dlt.table` functions are in the same Python file
(`pipeline/sensor_pipeline.py`) — they are by default.

## Dashboard

### `dashboard/deploy.sh`: `warehouse not found`
`ZB_WAREHOUSE_NAME` doesn't match any warehouse on the workspace. List:
```bash
databricks warehouses list --profile e2-demo-west
```
Set the right name in `setup/00_env.sh` and re-source.

### Widgets show "no data"
- Bronze is genuinely empty — run the simulator.
- Warehouse is stopped — start it.
- Dashboard is caching — use the refresh button (top-right of the dashboard).
- The dataset query in the JSON hardcodes `zerobus_demo.iot.*`. If you used a
  different catalog/schema, run the rename one-liner from the "Non-default
  catalog/schema names" section above.

### Dashboard auto-refresh isn't firing
Auto-refresh is a per-dashboard UI setting (not in the JSON). Open the
dashboard, click the clock icon, set "Auto-refresh every 10s."

## Queries

### `Table or view 'sensor_minute_agg' cannot be found`
The pipeline hasn't produced any gold rows yet. Wait 1–2 minutes after
starting the simulator, or check the pipeline UI for errors.

### Latency query reports huge `e2e_latency_p95_s`
You're looking at old data. The query window is `last 5 minutes` — if the
simulator was off for longer than that you'll get zero rows. If you just ran
it, wait ~5s and re-run; Zerobus commits are fast but the first batch after a
dry period can cold-start to ~1–2s.

## Clean-state reset

When all else fails:

```bash
# stop everything
databricks pipelines stop $PIPELINE_ID --profile e2-demo-west || true

# drop tables and re-create
WH_ID=$(databricks warehouses list --profile e2-demo-west --output json \
  | jq -r --arg n "$ZB_WAREHOUSE_NAME" '[.[] | select(.name == $n)][0].id')
databricks api post /api/2.0/sql/statements --profile e2-demo-west --json "$(jq -n \
  --arg wh "$WH_ID" --arg q "DROP CATALOG IF EXISTS zerobus_demo CASCADE" \
  '{warehouse_id:$wh, statement:$q, wait_timeout:"30s"}')"

# now repeat steps 3 onwards from docs/SETUP.md
```
