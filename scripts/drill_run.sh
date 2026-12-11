#!/usr/bin/env bash
# Runs the demo with every failure drill in sequence, then end of day + verify.
set -u
cd "$(dirname "$0")/.."
D=./demo.sh
st() { echo "  [$1]"; for p in 30910 30911 30912; do build/release/bin/ctl 127.0.0.1:$p status 2>/dev/null | sed 's/^/    /'; done; }
LATE_S=10 $D start --no-dashboard
sleep 15; st baseline
echo "== drill loss5";   $D drill loss5;    sleep 8; st "after 8s at 5% loss"; $D drill clear
echo "== drill burst";   $D drill burst;    sleep 6; st "after burst"
echo "== drill blackout"; $D drill blackout; sleep 1; st "1s into 3s blackout"; sleep 5; st "after blackout"
echo "== drill late";    $D drill late;     sleep 6; st "client C joined"
echo "== drill disconnect"; $D drill disconnect; sleep 3; st "after reconnect"
echo "== drill kill";    $D drill kill;     sleep 0.5; st "killed"; $D drill reset-kill
echo "== drill slow";    $D drill slow;     sleep 8; st "slow strategy (md_q should overflow -> resync)"; $D drill slow-off
sleep 5
$D stop
$D verify
