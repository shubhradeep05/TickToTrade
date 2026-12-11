#!/usr/bin/env bash
# Smoke test: exchange publishes heartbeats; control port answers; end-of-day works.
set -u
cd "$(dirname "$0")/.."
B=build/release/bin
mkdir -p run
$B/exchange --config config/demo.conf session_id=SMOKE00001 > run/smoke_exchange.log 2>&1 &
EX=$!
sleep 0.5
$B/moldcap --feed 239.192.1.1:30001 --seconds 2 --out run/smoke.cap
$B/ctl 127.0.0.1:30900 status
$B/ctl 127.0.0.1:30900 end
wait $EX
tail -3 run/smoke_exchange.log
$B/itchdump run/smoke.cap --summary
