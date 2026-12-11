#!/usr/bin/env bash
# Smoke test: exchange + agents for N seconds; capture the feed; print market status.
set -u
cd "$(dirname "$0")/.."
B=build/release/bin
N=${1:-10}
mkdir -p run
$B/exchange --config config/demo.conf > run/smoke_exchange.log 2>&1 &
EX=$!
sleep 0.3
$B/moldcap --feed 239.192.1.1:30001 --seconds $((N+1)) --out run/smoke.cap > run/smoke_moldcap.txt &
CAP=$!
$B/agent_sim --config config/demo.conf > run/smoke_agents.log 2>&1 &
AG=$!
sleep $N
$B/ctl 127.0.0.1:30902 status
$B/ctl 127.0.0.1:30900 status
kill -INT $AG; wait $AG
$B/ctl 127.0.0.1:30900 end > /dev/null
wait $CAP; cat run/smoke_moldcap.txt
wait $EX
$B/itchdump run/smoke.cap --summary
tail -2 run/smoke_agents.log
