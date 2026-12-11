#!/usr/bin/env bash
# Runs the Stage 8 optimisation experiments (each variant 3x, median reported) -> run/bench/experiments.txt
set -u
cd "$(dirname "$0")/.."
make -j8 apps > /dev/null && make -j8 OUT=build/o3 EXTRA=-O3 apps > /dev/null
R=${RUNS:-3}
out=run/bench/experiments.txt; mkdir -p run/bench; : > $out
bash scripts/bench_replay.sh baseline $R                    | tail -1 >> $out
bash scripts/bench_replay.sh recv_batch_1 $R recv_batch=1   | tail -1 >> $out
bash scripts/bench_replay.sh no_spin $R client_spin=0       | tail -1 >> $out
bash scripts/bench_replay.sh no_pinning $R client_cores=-1,-1,-1 | tail -1 >> $out
bash scripts/bench_replay.sh no_conflation $R t2_conflate=0 | tail -1 >> $out
EXSPIN=1 bash scripts/bench_replay.sh exchange_spin $R     | tail -1 >> $out
BIN=build/o3/bin bash scripts/bench_replay.sh O3 $R         | tail -1 >> $out
cat $out
