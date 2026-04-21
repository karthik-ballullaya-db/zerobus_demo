#!/usr/bin/env bash
# Convenience wrapper that applies the grants in 03_grant_permissions.sql using the
# SP id stored in .env by 02_create_service_principal.sh.
#
# Requires: a running SQL warehouse (set ZB_WAREHOUSE_NAME in 00_env.sh).

set -euo pipefail

: "${DATABRICKS_PROFILE:?run 'source setup/00_env.sh' first}"
: "${ZB_WAREHOUSE_NAME:?}"

here="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
env_file="$here/.env"

if [[ ! -f "$env_file" ]]; then
  echo "missing $env_file — run setup/02_create_service_principal.sh first" >&2
  exit 1
fi
set -a; source "$env_file"; set +a

PROFILE_FLAG=(--profile "$DATABRICKS_PROFILE")

wh_id="$(databricks warehouses list "${PROFILE_FLAG[@]}" --output json \
  | jq -r --arg n "$ZB_WAREHOUSE_NAME" '[.[] | select(.name == $n)][0].id // empty')"
if [[ -z "$wh_id" ]]; then
  echo "could not find warehouse: $ZB_WAREHOUSE_NAME" >&2
  exit 1
fi

sql=$(cat <<EOF
GRANT USE CATALOG ON CATALOG $ZB_CATALOG TO \`$ZB_CLIENT_ID\`;
GRANT USE SCHEMA  ON SCHEMA  $ZB_CATALOG.$ZB_SCHEMA TO \`$ZB_CLIENT_ID\`;
GRANT SELECT, MODIFY ON TABLE $ZB_CATALOG.$ZB_SCHEMA.$ZB_TABLE TO \`$ZB_CLIENT_ID\`;
EOF
)

echo ">> applying grants on warehouse $wh_id"
while IFS= read -r statement || [[ -n "$statement" ]]; do
  [[ -z "${statement//[[:space:]]/}" ]] && continue
  echo ">> running: ${statement:0:80}..."
  databricks api post /api/2.0/sql/statements "${PROFILE_FLAG[@]}" --json "$(jq -n \
    --arg wh "$wh_id" --arg q "$statement" \
    '{warehouse_id:$wh, statement:$q, wait_timeout:"30s"}')"
done <<< "$sql"
