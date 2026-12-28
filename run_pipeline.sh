#!/usr/bin/env sh
set -eu
REPO_ROOT="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
PYTHON="$REPO_ROOT/.venv/bin/python"
if [ ! -x "$PYTHON" ]; then
  PYTHON="python"
fi
exec "$PYTHON" "$REPO_ROOT/aws_dbt_snowflake_project/automation/pipeline.py" "$@"