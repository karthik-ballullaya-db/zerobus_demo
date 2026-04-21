#!/usr/bin/env bash
# Source this file before running the other setup scripts.
#   source setup/00_env.sh

export DATABRICKS_PROFILE="${DATABRICKS_PROFILE:-e2-demo-west}"

export ZB_CATALOG="${ZB_CATALOG:-karthik_auto_validator_1}"
export ZB_SCHEMA="${ZB_SCHEMA:-iot}"
export ZB_TABLE="${ZB_TABLE:-sensor_readings}"
export ZB_FQN="${ZB_CATALOG}.${ZB_SCHEMA}.${ZB_TABLE}"

export ZB_SP_DISPLAY_NAME="${ZB_SP_DISPLAY_NAME:-zerobus-demo-sp}"

export ZB_WAREHOUSE_NAME="${ZB_WAREHOUSE_NAME:-Shared endpoint}"

echo "profile=$DATABRICKS_PROFILE  target=$ZB_FQN  sp=$ZB_SP_DISPLAY_NAME"
