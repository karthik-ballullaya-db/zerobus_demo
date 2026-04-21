#!/usr/bin/env bash
# Creates the Zerobus IoT Lakeview dashboard in /Workspace/Shared/zerobus_demo/.
#   source setup/00_env.sh
#   bash dashboard/deploy.sh
set -euo pipefail
: "${DATABRICKS_PROFILE:?run 'source setup/00_env.sh' first}"
: "${ZB_WAREHOUSE_NAME:?}"

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROFILE_FLAG=(--profile "$DATABRICKS_PROFILE")

wh_id="$(databricks warehouses list "${PROFILE_FLAG[@]}" --output json \
  | jq -r --arg n "$ZB_WAREHOUSE_NAME" '[.[] | select(.name == $n)][0].id // empty')"
if [[ -z "$wh_id" ]]; then
  echo "warehouse not found: $ZB_WAREHOUSE_NAME" >&2
  exit 1
fi

serialized="$(jq -c . "$here/iot_sensors.lvdash.json")"

databricks lakeview create "${PROFILE_FLAG[@]}" --json "$(jq -n \
  --arg name "Zerobus IoT Demo" \
  --arg wh "$wh_id" \
  --arg parent "/Workspace/Shared/zerobus_demo" \
  --arg def "$serialized" \
  '{display_name:$name, warehouse_id:$wh, parent_path:$parent, serialized_dashboard:$def}')"

echo ">> dashboard created under /Workspace/Shared/zerobus_demo"
