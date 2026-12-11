#!/usr/bin/env bash
# Latency experiment harness (Stage 8): replay a fixed capture at 1x into a client (with the real
# exchange for the order port), discard warm-up, collect the client's latency histograms.
#   scripts/bench_replay.sh <label> <runs> [client key=value ...]
# Env: BIN (default build/release/bin), CAP (default run/replay_day.cap), SECS (default 25)
set -u
cd "$(dirname "$0")/.."
BIN=${BIN:-build/release/bin}
CAP=${CAP:-run/replay_day.cap}
SECS=${SECS:-25}
LABEL=$1; RUNS=$2; shift 2
mkdir -p run/bench
[ -f "$CAP" ] || build/release/bin/gen_capture --out "$CAP" --seed 11 --seconds 40 --rate 8000 > /dev/null
for r in $(seq 1 "$RUNS"); do
    D=run/bench/$LABEL.$r; rm -rf "$D"; mkdir -p "$D"
    $BIN/exchange --config config/demo.conf exchange_spin=${EXSPIN:-0} session_id=BENCH00001 journal= eod_file="$D/ex_eod.txt" md_feed=239.192.9.9:39999 > "$D/exchange.out" 2>&1 &
    EX=$!; sleep 0.3
    $BIN/client --config config/demo.conf client_feed=239.192.1.3:30003 start_from_seq1=1 warmup_s=8 log_dir="$D" \
        client_name=R client_user=BENCH1 client_control=127.0.0.1:30915 stale_ms=5000 "$@" > "$D/client.out" 2>&1 &
    CL=$!; sleep 1.5
    $BIN/replayer --cap "$CAP" --feed 239.192.1.3:30003 --speed 1 > "$D/replayer.out" &
    RP=$!
    sleep "$SECS"
    kill -INT $RP 2>/dev/null; wait $RP 2>/dev/null
    kill -INT $CL; wait $CL
    kill -INT $EX; sleep 0.2; kill -INT $EX 2>/dev/null; wait $EX 2>/dev/null
done
python3 - "$LABEL" "$RUNS" <<'PY'
import sys, statistics
label, runs = sys.argv[1], int(sys.argv[2])
segs = {}
for r in range(1, runs + 1):
    try:
        for line in open(f"run/bench/{label}.{r}/client_R_latency.txt"):
            p = line.split()
            if len(p) == 6 and p[1].isdigit() and p[2].isdigit():
                segs.setdefault(p[0], []).append((int(p[1]), int(p[2]), int(p[3]), int(p[4])))
    except FileNotFoundError:
        pass
def med(seg, i):
    v = [x[i] for x in segs.get(seg, []) if x[0] > 0]
    return (statistics.median(v), min(v), max(v)) if v else (0, 0, 0)
out = [label]
for seg in ("k2u", "decode", "t2t"):
    p50, p99 = med(seg, 1), med(seg, 2)
    out.append(f"{seg} p50 {p50[0]/1000:.2f}us [{p50[1]/1000:.2f}-{p50[2]/1000:.2f}] p99 {p99[0]/1000:.2f}us [{p99[1]/1000:.2f}-{p99[2]/1000:.2f}]")
n = [x[0] for x in segs.get("t2t", [])]
out.append(f"t2t samples/run {statistics.median(n) if n else 0:.0f}")
print(" | ".join(out))
PY
