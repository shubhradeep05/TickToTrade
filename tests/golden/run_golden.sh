#!/usr/bin/env bash
# Golden test (Step 9.3): fixed seed -> deterministic capture -> backtest -> hash of the full
# ordered log of order requests and fills. If behaviour changes, this fails; update
# tests/golden/expected.hash ON PURPOSE (and say why in the commit message):
#   tests/golden/run_golden.sh --update
set -euo pipefail
cd "$(dirname "$0")/../.."
B=${BIN_DIR:-build/${BUILD:-release}/bin}
mkdir -p run
$B/gen_capture --out run/golden.cap --seed 42 --seconds 10 > /dev/null
got=$($B/backtest --config tests/golden/golden.conf --cap run/golden.cap | awk '/order_log_hash/ {print $2}')
if [ "${1:-}" = "--update" ]; then echo "$got" > tests/golden/expected.hash; echo "golden hash updated: $got"; exit 0; fi
want=$(cat tests/golden/expected.hash)
if [ "$got" = "$want" ]; then echo "GOLDEN PASS ($got)"; else echo "GOLDEN FAIL: got $got want $want"; exit 1; fi
