#!/usr/bin/env bash
# Uploads sensor_pipeline.py to /Workspace/Shared/zerobus_demo/ and creates the pipeline.
#
#   source setup/00_env.sh
#   bash pipeline/deploy.sh

set -euo pipefail

: "${DATABRICKS_PROFILE:?run 'source setup/00_env.sh' first}"

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROFILE_FLAG=(--profile "$DATABRICKS_PROFILE")

remote_dir="/Workspace/Shared/zerobus_demo"
remote_file="$remote_dir/sensor_pipeline.py"

echo ">> creating $remote_dir"
databricks workspace mkdirs "$remote_dir" "${PROFILE_FLAG[@]}" || true

echo ">> uploading sensor_pipeline.py"
databricks workspace import "$remote_file" \
  --file "$here/sensor_pipeline.py" \
  --language PYTHON --format SOURCE --overwrite "${PROFILE_FLAG[@]}"

echo ">> creating pipeline"
databricks pipelines create --json @"$here/pipeline.json" "${PROFILE_FLAG[@]}"

echo ">> done — start the pipeline from the Lakeflow UI or run:"
echo "     databricks pipelines list-pipelines ${PROFILE_FLAG[*]}"
echo "     databricks pipelines start-update <pipeline_id> ${PROFILE_FLAG[*]}"
