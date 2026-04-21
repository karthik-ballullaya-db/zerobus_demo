#!/usr/bin/env bash
# Runs setup/01_create_catalog_table.sql against the configured workspace via the
# Statement Execution API (the modern CLI has no `sql-queries -f` command).
#
# Substitutes ${ZB_CATALOG}/${ZB_SCHEMA}/${ZB_TABLE} from setup/00_env.sh and
# submits each semicolon-terminated statement one at a time — the Statement
# Execution API only accepts a single statement per call.
#
# Usage:
#   source setup/00_env.sh
#   bash setup/01_create_catalog_table.sh

set -euo pipefail

: "${DATABRICKS_PROFILE:?run 'source setup/00_env.sh' first}"
: "${ZB_CATALOG:?}"
: "${ZB_SCHEMA:?}"
: "${ZB_TABLE:?}"
: "${ZB_WAREHOUSE_NAME:?}"

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
sql_file="$here/01_create_catalog_table.sql"

PROFILE_FLAG=(--profile "$DATABRICKS_PROFILE")

wh_id="$(databricks warehouses list "${PROFILE_FLAG[@]}" --output json \
  | jq -r --arg n "$ZB_WAREHOUSE_NAME" '[.[] | select(.name == $n)][0].id // empty')"
if [[ -z "$wh_id" ]]; then
  echo "warehouse not found: $ZB_WAREHOUSE_NAME" >&2
  echo "list with: databricks warehouses list ${PROFILE_FLAG[*]}" >&2
  exit 1
fi
echo ">> using warehouse $wh_id"

# envsubst needs the vars exported (00_env.sh already does that).
rendered="$(envsubst '${ZB_CATALOG} ${ZB_SCHEMA} ${ZB_TABLE}' < "$sql_file")"

# Split on ;, trim whitespace, run each non-empty statement.
echo "$rendered" | awk 'BEGIN{RS=";"} {
  gsub(/^[[:space:]]+|[[:space:]]+$/, "", $0)
  if (length($0) > 0) print $0 "\x1f"   # separator so read can chunk them
}' | while IFS= read -r -d $'\x1f' stmt; do
  [[ -z "$stmt" ]] && continue
  echo ">> running: ${stmt:0:80}..."
  resp="$(databricks api post /api/2.0/sql/statements "${PROFILE_FLAG[@]}" \
    --json "$(jq -n --arg wh "$wh_id" --arg q "$stmt" \
      '{warehouse_id:$wh, statement:$q, wait_timeout:"30s"}')")"
  state="$(echo "$resp" | jq -r '.status.state // "UNKNOWN"')"
  if [[ "$state" != "SUCCEEDED" ]]; then
    echo "FAILED ($state):" >&2
    echo "$resp" | jq '.status' >&2
    exit 1
  fi
  echo "   $state"
done

echo ">> all statements applied"
