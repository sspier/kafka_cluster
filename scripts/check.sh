#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
require_command "$PYTHON"
"$PYTHON" "$ROOT_DIR/tests/static/check_repository.py"
