#!/usr/bin/env bash
# Full-system smoke run: exchange + relay (1% loss) + agents + client A for N seconds,
# then end of day and compare books/positions.
set -u
cd "$(dirname "$0")/.."
B=build/${BUILD:-release}/bin
N=${1:-20}
rm -rf run; mkdir -p run
$B/exchange --config config/demo.conf > run/exchange.out 2>&1 &
EX=$!; sleep 0.3
$B/lossy_relay --config config/demo.conf > run/relay.out 2>&1 &
RL=$!
$B/agent_sim --config config/demo.conf > run/agents.out 2>&1 &
AG=$!; sleep 1
$B/client --config config/demo.conf ${CLIENT_ARGS:-} > run/client_A.out 2>&1 &
CL=$!
sleep $N
$B/ctl 127.0.0.1:30910 status
$B/ctl 127.0.0.1:30901 status
$B/ctl 127.0.0.1:30900 end > /dev/null   # end of day first (books stay as they are)
sleep 2
$B/ctl 127.0.0.1:30910 status
kill -INT $CL; wait $CL
kill -INT $AG; wait $AG
kill -INT $RL; wait $RL
wait $EX
echo "--- exchange eod"; cat run/exchange_eod.txt | grep -v "^pos AG"
echo "--- client eod"; cat run/client_A_eod.txt
echo "--- latency"; cat run/client_A_latency.txt
tail -3 run/client_A.out
