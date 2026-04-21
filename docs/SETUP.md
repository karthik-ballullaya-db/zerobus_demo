# Setup — step by step

Walks from a fresh checkout to a running demo. Target workspace is
**`e2-demo-west`**; the CLI profile of the same name must exist in
`~/.databrickscfg`.

## 0. Prerequisites

| Requirement | How to check | How to install |
|-------------|--------------|----------------|
| Databricks CLI v0.218+ | `databricks --version` | `brew install databricks` (or see docs.databricks.com/dev-tools/cli) |
| `jq` | `jq --version` | `brew install jq` |
| Python 3.9+ | `python3 --version` | `brew install python` |
| Workspace profile | `databricks auth env --profile e2-demo-west` prints a host | `databricks auth login --profile e2-demo-west --host https://...` |
| Admin-ish permissions | Ability to create catalogs + service principals in `e2-demo-west` | Ask the workspace admin |
| Running serverless warehouse | `databricks warehouses list --profile e2-demo-west` shows one in `RUNNING` | Start one in the SQL UI |

A running warehouse isn't strictly required for `setup/01` if you paste the
SQL into the SQL editor; it *is* required for `setup/03_grant_permissions.sh`
and `dashboard/deploy.sh`.

## 1. Clone / open the repo

```bash
cd /Users/karthik.ballullaya/Documents/att_mx/zerobus_test
```

## 2. Load environment vars

```bash
source setup/00_env.sh
# prints: profile=e2-demo-west  target=zerobus_demo.iot.sensor_readings  sp=zerobus-demo-sp
```

You can override any variable before sourcing — e.g.
`ZB_WAREHOUSE_NAME="My Warehouse" source setup/00_env.sh`.

## 3. Create catalog, schema, bronze table

The modern Databricks CLI has no `sql-queries -f` command, so we drive the
Statement Execution API. Easiest is the helper script:

```bash
bash setup/01_create_catalog_table.sh
```

It renders `${ZB_CATALOG}`/`${ZB_SCHEMA}`/`${ZB_TABLE}` from your shell env
and submits `CREATE CATALOG` / `CREATE SCHEMA` / `CREATE TABLE` one at a time
(the API only accepts a single statement per call).

Expected output:
```
>> using warehouse 0123abc...
>> running: CREATE CATALOG IF NOT EXISTS karthik_auto_validator_1 ...
   SUCCEEDED
>> running: CREATE SCHEMA IF NOT EXISTS karthik_auto_validator_1.iot ...
   SUCCEEDED
>> running: CREATE TABLE IF NOT EXISTS karthik_auto_validator_1.iot.sensor_readings ...
   SUCCEEDED
>> all statements applied
```

**Manual fallback**: open the SQL editor on `e2-demo-west`, paste
`setup/01_create_catalog_table.sql`, replace the `${ZB_...}` placeholders with
real values, run.

Verify:
```bash
databricks tables get zerobus_demo.iot.sensor_readings --profile e2-demo-west
```

## 4. Create service principal + OAuth secret

```bash
bash setup/02_create_service_principal.sh
```

Expected output:
```
>> looking up service principal: zerobus-demo-sp
>> creating service principal
>> service principal id=12345  applicationId=abcd1234-5678-...
>> minting OAuth secret for SP 12345
>> wrote /Users/.../zerobus_test/.env
>> next:  bash setup/03_grant_permissions.sh
```

The script writes `.env` with `umask 077` so only you can read it. Sanity:

```bash
grep -E '^(DATABRICKS_HOST|ZB_CLIENT_ID|ZB_TABLE_FQN)=' .env
```

You should see three non-empty values. `ZB_CLIENT_SECRET` should be set but is
omitted from the sanity print for hygiene.

## 5. Grant the SP access to the table

```bash
bash setup/03_grant_permissions.sh
```

Under the covers it runs:
```sql
GRANT USE CATALOG ON CATALOG zerobus_demo TO `<sp-app-id>`;
GRANT USE SCHEMA  ON SCHEMA  zerobus_demo.iot TO `<sp-app-id>`;
GRANT SELECT, MODIFY ON TABLE zerobus_demo.iot.sensor_readings TO `<sp-app-id>`;
```

Verify:
```bash
databricks grants get table zerobus_demo.iot.sensor_readings --profile e2-demo-west
```

You should see your SP's `applicationId` with `SELECT` and `MODIFY`.

## 6. Deploy and start the declarative pipeline

```bash
bash pipeline/deploy.sh
```

This uploads `sensor_pipeline.py` to `/Workspace/Shared/zerobus_demo/` and
creates the pipeline. The output ends with the pipeline id. Start it:

```bash
PIPELINE_ID=$(databricks pipelines list-pipelines --profile e2-demo-west \
  --output json | jq -r '.[] | select(.name=="zerobus_iot_demo") | .pipeline_id')

databricks pipelines start-update $PIPELINE_ID --profile e2-demo-west
```

Watch it reach `RUNNING` in the Lakeflow UI. First run takes 1–2 minutes on
serverless; subsequent updates are incremental.

## 7. Deploy the dashboard

```bash
bash dashboard/deploy.sh
```

Output ends with `dashboard created under /Workspace/Shared/zerobus_demo`.
Open it in the workspace — widgets will all show "no data" until the simulator
runs.

## 8. Install simulator deps

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r simulator/requirements.txt
```

## 9. Smoke test

Short 10-second burst to verify the whole path:

```bash
python simulator/sensor_simulator.py --rate 50 --duration 10 --anomaly-rate 0.1
```

Expected output:
```
zerobus simulator: 200 virtual sensors across 5 sites -> zerobus_demo.iot.sensor_readings
target rate: 50 events/s  anomaly rate: 10.00%  duration: 10s
  sent=     100  rate=   50.0/s  elapsed=   2.0s
  sent=     200  rate=   50.0/s  elapsed=   4.0s
  ...
flushing final batch...
done: sent=500 in 10.0s (avg 50/s)
```

Confirm rows landed:
```bash
cat queries/01_freshness.sql
# paste into SQL editor, expect rows_total ≈ 500, e2e_latency_p95_s < 5
```

## 10. Ready to demo

You're done. Jump to `docs/DEMO_GUIDE.md` for the talk track.

## Cleanup

```bash
# Stop pipeline
databricks pipelines stop $PIPELINE_ID --profile e2-demo-west
databricks pipelines delete $PIPELINE_ID --profile e2-demo-west

# Drop data
WH_ID=$(databricks warehouses list --profile e2-demo-west --output json \
  | jq -r --arg n "$ZB_WAREHOUSE_NAME" '[.[] | select(.name == $n)][0].id')
databricks api post /api/2.0/sql/statements --profile e2-demo-west --json "$(jq -n \
  --arg wh "$WH_ID" --arg q "DROP CATALOG zerobus_demo CASCADE" \
  '{warehouse_id:$wh, statement:$q, wait_timeout:"30s"}')"

# Delete service principal (id is in .env)
source .env
databricks service-principals delete "$ZB_SP_ID" --profile e2-demo-west

# Delete local state
rm .env
rm -rf .venv
```
