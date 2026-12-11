#!/usr/bin/env bash
# Step 4.3: intensity sweep - agent order rate vs intensity, feed msg/s, and where receivers start dropping.
set -u
cd "$(dirname "$0")/.."
B=build/release/bin; D=run/sweep; rm -rf $D; mkdir -p $D
$B/exchange --config config/demo.conf journal= eod_file=$D/eod.txt > $D/ex.out 2>&1 & EX=$!; sleep 0.3
$B/moldcap --feed 239.192.1.1:30001 --seconds 1000 --gaps-out $D/gaps.txt > $D/cap.out & CAP=$!
$B/agent_sim --config config/demo.conf > $D/ag.out 2>&1 & AG=$!; sleep 3
echo "| intensity | agent orders/s (measured) | expected (x intensity-1 rate) | feed msg/s | receiver gaps in window |"
echo "|---:|---:|---:|---:|---:|"
base=0
for I in 1 2 4 8 16; do
  $B/ctl 127.0.0.1:30902 intensity $I > /dev/null; sleep 3
  s0=$($B/ctl 127.0.0.1:30900 status | awk '{print $4}'); g0=$(wc -l < $D/gaps.txt); t0=$(date +%s.%N)
  sleep 8
  s1=$($B/ctl 127.0.0.1:30900 status | awk '{print $4}'); g1=$(wc -l < $D/gaps.txt); t1=$(date +%s.%N)
  r=$($B/ctl 127.0.0.1:30902 status | head -1 | grep -o 'rate [0-9]*' | awk '{print $2}')
  [ $I = 1 ] && base=$r
  echo "| $I | $r | $((base * I)) | $(python3 -c "print(int(($s1-$s0)/($t1-$t0)))") | $((g1-g0)) |"
done
kill -INT $AG; wait $AG; $B/ctl 127.0.0.1:30900 end >/dev/null; wait $EX; kill -INT $CAP; wait $CAP
