#!/usr/bin/env bash
# Step 9.1: run the live system, capture the clean feed, then replay the exchange's INPUT
# journal through the same engine and check the ITCH stream is byte-identical per sequence number.
set -u
cd "$(dirname "$0")/../.."
B=build/${BUILD:-release}/bin
N=${1:-15}
rm -rf run; mkdir -p run
$B/moldcap --feed 239.192.1.1:30001 --out run/live.cap --seconds $((N+8)) > run/moldcap.out &
CAP=$!; sleep 0.3
$B/exchange --config config/demo.conf > run/exchange.out 2>&1 &
EX=$!; sleep 0.3
$B/agent_sim --config config/demo.conf > run/agents.out 2>&1 &
AG=$!
sleep $N
$B/ctl 127.0.0.1:30900 end > /dev/null; sleep 1
kill -INT $AG; wait $AG
wait $EX; wait $CAP
$B/exchange --config config/demo.conf --replay run/exchange.journal --capture run/replay.cap | head -1
$B/capcompare run/live.cap run/replay.cap
