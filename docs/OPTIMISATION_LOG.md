# Optimisation log

Every performance experiment, including the ones that did not help. Machine and method are in
[RESULTS.md](RESULTS.md#environment). Component benchmarks: `bench_components` on
`run/bench.cap` (`gen_capture --seed 7 --seconds 120 --rate 20000`: 2,151,049 ITCH messages),
median of 5 runs, one core. Live experiments: `scripts/bench_replay.sh` replays
`run/replay_day.cap` (`gen_capture --seed 11 --seconds 40 --rate 8000`) at 1× into a client
(real exchange for the order port), discards the first 8 s (warm-up), 3 runs per variant, median
(min–max) reported. Raw output: `run/bench/experiments.txt`.

---

## OPT-01  Size the order-ref hash table to the working set
Hypothesis: the book builder's `FlatHashMap` was pre-sized for 1 M orders (2²¹ slots × 16 B =
32 MB). With only a few thousand live orders, lookups are spread over 32 MB and miss L2/L3 on
almost every message; a table sized for 64 K orders (2 MB) stays cache-resident.
Change:     `BookBuilder(64, 1<<20)` → `BookBuilder(64, 1<<16)` (new `book_max_orders` config,
            default 65,536; full = reject + count + resync, never grow, DD-09).
Setup:      `bench_components run/bench.cap`, decode + order-level book, single thread.
Result:     **13.2 → 20.9 M msg/s (+58 %)**. Sized for 256 K: 19.1 M msg/s.
Kept?       Yes. Side effect: a real Nasdaq day needs millions of slots, so the real-data reader
            sizes for 16 M explicitly (Step 10.5).

## OPT-02  FlatHashMap + sorted-array levels vs std::unordered_map + std::map
Hypothesis: open addressing and a contiguous level array beat node-based containers.
Change:     reference "correct first" book (`std::unordered_map` refs, `std::map` levels) vs ours.
Setup:      as OPT-01, both with oversized capacity.
Result:     13.3 (std) vs 13.2 (ours, 32 MB table) M msg/s — **no gain**. Only after OPT-01
            (right-sized table) does ours win: 20.9 vs 13.3 M msg/s (+57 %).
Kept?       Yes, together with OPT-01. Lesson logged honestly: the data structure alone did not
            help; memory footprint did. The std containers only held live orders and so were
            cache-resident "for free".

## OPT-03  Batch receive with recvmmsg
Hypothesis: one syscall per packet; batching 32 should cut T1 cost and its tail.
Change:     `recv_batch=1` (one packet per `recvmmsg`) vs `recv_batch=32` (default).
Setup:      replay harness, 3 runs.
Result:     kernel→user p99 54.3 → 27.1 µs; T1 decode p99 1.82 → 1.50 µs; tick-to-trade p50
            37.9 → 32.3 µs, p99 270 → 176 µs. p50s barely move at this packet rate (~4 k pkt/s,
            batches are usually 1 packet) — the gain is in bursts.
Kept?       Yes.

## OPT-04  Busy-spin vs sleeping hot threads (DD-39)
Hypothesis: waking a sleeping thread costs tens of µs; spinning reacts in nanoseconds.
Change:     `client_spin=0` (50 µs sleep when idle) vs spin with `_mm_pause`.
Result:     kernel→user p50 1.8 → 71.7 µs; tick-to-trade p50 32 → 168 µs, p99 176 → 385 µs (5×).
Kept?       Spin. Cost: 3 cores at 100 % per client.

## OPT-05  Pinning hot threads to separate physical cores
Hypothesis: pinning avoids migrations and cache refills.
Change:     `client_cores=-1,-1,-1` (no pinning) vs 2,4,6.
Result:     no measurable difference (31.2/168 vs 32.3/176 µs, within run-to-run spread).
Kept?       Yes (no cost, and it matters on bare metal with `isolcpus`). Honest note: in a WSL2 VM
            the vCPU → physical core mapping is the hypervisor's, so this experiment cannot show it.

## OPT-06  Conflation: strategy once per symbol per drained batch
Hypothesis: evaluating the strategy on every message wastes work under bursts and builds queueing
delay in md_q; evaluating the newest book once per batch keeps T2 ahead. (Also fixes the
`slow` drill's backlog behaviour.)
Change:     `t2_conflate=0` vs 1.
Result:     tick-to-trade p50 37.9 → 32.3 µs, p99 184 → 176 µs; kernel→user p99 33.8 → 27.1 µs.
Kept?       Yes. Side effect: fewer, later decisions (live/sim comparison accounts for it).

## OPT-07  Exchange busy-polls instead of sleeping in epoll_wait
Hypothesis: the client's `send()` p50 was ~21 µs. On loopback the sender's syscall performs the
receiver's TCP processing and, if the exchange thread is asleep in `epoll_wait`, the wake-up
(an IPI — expensive in a VM). If the receiver never sleeps, the sender never pays the wake-up.
Change:     `exchange_spin=1` (epoll timeout 0).
Result:     T7−T6 send p50 21.0 → 10.0 µs; **tick-to-trade p50 32.3 → 20.0 µs, p99 176 → 80 µs**.
Kept?       Available as a config switch (costs the exchange a core); off by default so the demo
            fits on a laptop. Lesson: a component's latency can be set by its *peer's* idle policy.

## OPT-08  -O2 → -O3 (with -march=native)
Hypothesis: more inlining/vectorisation helps the hot path.
Change:     `make OUT=build/o3 EXTRA=-O3`.
Result:     tick-to-trade p50 35.8 µs, p99 233 µs vs 32.3 / 176 µs — **no gain** (slightly worse,
            within noise for p50). The hot path is dominated by syscalls and cache misses, not ALU.
Kept?       No; stay on -O2. (PGO not tried yet.)

## Not yet tried
* PGO (`-fprofile-generate/use`), prefetching the next order's hash slot, a struct-layout pass on
  `BookOrder`, `perf`-guided work (perf isn't available for this WSL kernel without building it).
