#!/usr/bin/env bash
# Integration test (Step 9.5 / §16): all processes for N seconds at 1% loss, late joiner, then
# end of day and verify (book hashes + positions + counters). Exit code = verify result.
set -u
cd "$(dirname "$0")/../.."
N=${1:-30}
LATE_S=$((N / 3)) ./demo.sh start --no-dashboard
sleep "$N"
./demo.sh status || true
./demo.sh stop
./demo.sh verify
