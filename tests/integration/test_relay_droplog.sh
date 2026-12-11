#!/usr/bin/env bash
# Stage 3 "done when": (1) a receiver on the clean feed sees every sequence number exactly once;
# (2) with injected loss, the relay's drop log lists exactly the gaps the receiver on the lossy
# feed saw (compared as sets of missing message sequence numbers).
set -u
cd "$(dirname "$0")/../.."
B=build/${BUILD:-release}/bin
N=${1:-30}
D=run/droplog; rm -rf "$D"; mkdir -p "$D"
$B/moldcap --feed 239.192.1.1:30001 --seconds $((N+12)) > "$D/clean.txt" &
C1=$!
$B/moldcap --feed 239.192.1.2:30002 --seconds $((N+12)) --gaps-out "$D/gaps.txt" > "$D/lossy.txt" &
C2=$!; sleep 0.3
$B/lossy_relay --config config/demo.conf relay_drop=${DROP:-0.01} relay_drop_log="$D/drops.txt" > "$D/relay.out" 2>&1 &
RL=$!; sleep 0.2
$B/exchange --config config/demo.conf journal= eod_file="$D/eod.txt" > "$D/exchange.out" 2>&1 &
EX=$!; sleep 0.3
$B/agent_sim --config config/demo.conf > "$D/agents.out" 2>&1 &
AG=$!
sleep "$N"
$B/ctl 127.0.0.1:30900 end > /dev/null; sleep 1
kill -INT $AG; wait $AG; wait $EX; wait $C1; wait $C2; kill -INT $RL; wait $RL
echo "clean feed : $(cat "$D/clean.txt")"
echo "lossy feed : $(cat "$D/lossy.txt")"
python3 - "$D" <<'PY'
import sys
d = sys.argv[1]
drop, gap = set(), set()
for line in open(f"{d}/drops.txt"):
    p = line.split()
    if len(p) == 2 and p[0].isdigit():
        s, c = int(p[0]), int(p[1]); drop.update(range(s, s + c))
for line in open(f"{d}/gaps.txt"):
    s, c = map(int, line.split()); gap.update(range(s, s + c))
clean = open(f"{d}/clean.txt").read()
ok_clean = " gaps 0 " in clean and " dup_msgs 0 " in clean
print(f"relay dropped {len(drop)} messages; receiver saw {len(gap)} missing; identical sets: {drop == gap}")
if drop != gap:
    print(f"  only in drop log: {sorted(drop - gap)[:10]}  only in receiver gaps: {sorted(gap - drop)[:10]}")
print(f"clean feed: every sequence exactly once: {ok_clean}")
print("PASS" if drop == gap and ok_clean and drop else "FAIL")
sys.exit(0 if drop == gap and ok_clean and drop else 1)
PY
