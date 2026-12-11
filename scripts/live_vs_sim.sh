#!/usr/bin/env bash
# Step 9.4: run live on the clean feed while capturing it, replay the capture in sim mode, compare decisions.
set -u
cd "$(dirname "$0")/.."
B=build/release/bin
N=${1:-60}
D=run/lvs; rm -rf "$D"; mkdir -p "$D"
$B/moldcap --feed 239.192.1.1:30001 --out "$D/live.cap" --seconds $((N+10)) > "$D/moldcap.out" &
CAP=$!; sleep 0.3
$B/exchange --config config/demo.conf journal="$D/exchange.journal" eod_file="$D/exchange_eod.txt" > "$D/exchange.out" 2>&1 &
EX=$!; sleep 0.3
$B/agent_sim --config config/demo.conf > "$D/agents.out" 2>&1 &
AG=$!; sleep 0.5
$B/client --config config/demo.conf client_feed=239.192.1.1:30001 log_decisions=1 log_dir="$D" > "$D/client.out" 2>&1 &
CL=$!
sleep "$N"
$B/ctl 127.0.0.1:30900 end > /dev/null; sleep 2
kill -INT $CL; wait $CL; kill -INT $AG; wait $AG; wait $EX; wait $CAP
$B/backtest --config config/demo.conf --cap "$D/live.cap" --decisions "$D/sim_decisions.txt" --orderlog "$D/sim_orders.txt" | head -1
python3 tools/compare_decisions.py "$D/client_A.log" "$D/sim_decisions.txt" "$D/sim_orders.txt"
