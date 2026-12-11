# Results

Golden rule: every number here has the command that produced it. Measured on 2026-11-30.

## Environment

| | |
|---|---|
| CPU | Intel Core i5-12500H (12th gen), 8 cores / 16 threads visible to WSL; `constant_tsc` + `nonstop_tsc` present; TSC 3.110 GHz |
| OS | Windows 11 → WSL2 2.7.10, kernel 6.18.33.2-microsoft-standard-WSL2, Ubuntu 24.04.4 |
| Memory | 7 GB visible to WSL |
| Compiler | g++ 13.3.0, `-std=c++20 -O2 -march=native -DNDEBUG` (release) |
| Network | loopback multicast (239.192.0.0/14), `net.core.rmem_max` = 4 MB (no sudo to raise it) |
| Pinning | client A T1/T2/T3 on CPUs 2/4/6, client B on 8/10/12 (distinct physical cores per `lscpu -e`); hot threads busy-spin |
| Load | exchange, relay, agent simulator, 1–3 clients and the dashboard on the same laptop; other desktop apps open |
| Caveat | WSL2 is a Hyper-V VM: no `isolcpus`/`nohz_full`, timer/IPI costs are higher than bare metal |

Config used: `config/demo.conf` (each process also logs its "config used" dump at start-up).

## Correctness (the MVP acceptance tests)

| Test | Command | Result |
|---|---|---|
| All unit + component tests (release / ASan+UBSan / TSan) | `make test`, `make BUILD=sanitize test`, `make BUILD=tsan test` | 7 test binaries, **all pass in all three builds** |
| Decoder fuzz, ASan+UBSan | `TTT_FUZZ_ITERS=3000000 build/sanitize/bin/test_fuzz_decoders` | 3 × 10⁶ random inputs (0–2000 B) through every decoder + TCP framer: clean |
| Engine property test | `build/release/bin/test_engine` | 10⁶ random orders: books rebuilt from ITCH == engine after **every** order; entered = 2×executed + cancelled + resting; never crossed |
| Scripted sequencer tests (§16.3) + soak | `build/release/bin/test_sequencer` | 15 scripts pass; 200 k messages through 5 % drop + 2 % dup + 5 % reorder + 20 % lost replies: every seq applied exactly once, in order |
| Clean feed: every seq exactly once | `tests/integration/test_relay_droplog.sh 30` | 143,912 messages, 0 gaps, 0 duplicates |
| Drop log == receiver gaps (1 % loss) | same | relay dropped 1,469 messages; receiver saw exactly those 1,469 missing (identical sets) |
| Journal replay byte-identical (DD-51) | `tests/integration/test_replay_identical.sh 15` | **71,334 / 71,334 ITCH messages byte-identical**, same session |
| Golden test (DD-52/Step 9.3) | `tests/golden/run_golden.sh` | `98fbbab48c350147` — deterministic across runs and across the refactors listed in DESIGN.md |
| Full demo + every drill, then verify | `scripts/drill_run.sh` | 3 clients (one 10 s late, one mid-run): **8/8 book hashes MATCH** per client, applied up to the exchange's last seq, **positions RECONCILED**, 0 unrecovered gaps, 0 crossed books, 0 risk breaches → **PASS** |
| Zero hot-path allocations (Step 8.5) | `make BUILD=allocheck apps && BUILD=allocheck scripts/smoke_full.sh 45` | counting `operator new` active (`alloc_check 1`), ~40 s of live trading on T1/T2/T3: **0 allocations** |

### Drill results (`scripts/drill_run.sh`, 1 % base loss)

| Drill | What happened (client status lines) |
|---|---|
| `loss5` (5 % loss, 8 s) | gaps 407 → 1,347, **all 1,347 recovered** by re-request, feed LIVE |
| `burst` (3,000 packets) | gap outside the (deliberately small) retransmit window → silence → retries → **snapshot** → LIVE |
| `blackout` (3 s) | **STALE within 1 s**, quotes pulled (open 8 → 0); after the blackout: snapshot, LIVE, quoting again |
| `late` (client C) | joined mid-run via snapshot, LIVE, trading within seconds |
| `disconnect` | gateway dropped TCP → reconnect → sequenced replay; positions still reconcile at end of day |
| `kill` | **all orders cancelled within 0.5 s** (open 8 → 0), kill banner; manual `reset-kill` |
| `slow` (20 ms strategy) | md_q overflow → feed marked broken → T2 drains → **one** throttled snapshot resync (no storm) |
| `restart-exchange` | new session id → client resets sequence + books → snapshot (see DESIGN DD-41) |

## Market simulator (Stage 4)

`scripts/rate_sweep.sh` (agents + exchange + capture on the clean feed, 8 s windows):

| intensity | agent orders/s | expected (linear) | feed msg/s | receiver gaps |
|---:|---:|---:|---:|---:|
| 1 | 4,148 | 4,148 | 4,881 | 0 |
| 2 | 8,022 | 8,296 | 9,262 | 0 |
| 4 | 15,718 | 16,592 | 19,541 | 0 |
| 8 | 30,071 | 33,184 | 34,298 | 0 |
| 16 | 56,820 | 66,368 | 64,893 | 0 |

Rate tracks intensity within ±10 % up to 8; at 16 the single-threaded agent simulator saturates
(−14 %). No receiver drops up to ~65 k msg/s.

Market quality (`itchdump run/lvs/live.cap --market`, 60 s live capture): **both sides present on
99.96 %** of 293,250 book updates; spread 1–5 ticks on **92.9 %** of two-sided updates
(1: 32.8 %, 2: 32.0 %, 3: 20.1 %, 4: 4.5 %, 5: 3.4 %).

## Throughput (single core, `bench_components run/bench.cap`, median of 5)

| benchmark | result |
|---|---:|
| ITCH decode only | 76–79 M msg/s |
| decode + order-level book (as shipped, sized to working set) | **20.9 M msg/s** |
| decode + book, std::unordered_map + std::map reference | 13.3 M msg/s |
| full feed handler: sequencer + decode + MdEvent + book | 11.0 M msg/s |
| pre-trade risk, 11 checks | **6.3 ns/check** |
| strategy (signal + desired quotes) | 2.0 ns/call |

### Real Nasdaq data (Step 10.5)

```
curl -sS -m 420 'https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/01302019.NASDAQ_ITCH50.gz' | zcat | \
    build/release/bin/itch_file_reader - --symbol AAPL --at 10:00:00
```
First 1.1 GB (compressed) of 30 Jan 2019, 03:03 → 10:38 market time:

| | |
|---|---|
| messages | **86,180,599** |
| decode + order-level book | **3.0 M msg/s** (excluding download/gunzip; 1.6 M resting orders → larger working set than the demo) |
| symbols | 8,714 |
| peak resting orders | 1,623,902 |
| book messages applied (A F E C X D U) | 84,596,621 with **0 unknown refs** |
| skipped (types not implemented: P I L H Q Y J V…) | 1,272,662 via the decoder's skip-unknown path |

AAPL top of book at 10:00:00: bid 160.76 × 10 / ask 160.80 × 100 (5 levels each side in `run/nasdaq/report.txt`).

## Latency

Definitions (DD-50): **internal tick-to-trade** = T7 − T0 (recvmmsg returned → `send()` returned),
only for updates that caused an order. **Kernel-to-user** = T0 (realtime) − `SO_TIMESTAMPNS`.
**Exchange-observed reaction** = OUCH `Accepted.ts` − ITCH ts of the triggering message (same
exchange clock; includes the relay hop, both loopback legs, exchange inbound processing).

### Replay harness (Step 8.3 hygiene)

`scripts/run_experiments.sh`: the same 40 s capture (`gen_capture --seed 11 --rate 8000`) replayed
at 1× into a client; first 8 s discarded; 3 runs; median [min–max]; ~1,960 tick-to-trade samples per run.

| variant | kernel→user p50 / p99 | T1 decode p50 / p99 | **tick-to-trade p50 / p99** |
|---|---|---|---|
| baseline (spin, pinned, recvmmsg 32, conflation) | 1.82 / 27.1 µs | 0.15 / 1.50 µs | **32.3 / 176 µs** |
| exchange busy-polls (`exchange_spin=1`) | 1.95 / 22.0 µs | 0.15 / 1.44 µs | **20.0 / 80 µs** |
| recvmmsg batch 1 | 1.89 / 54.3 µs | 0.16 / 1.82 µs | 37.9 / 270 µs |
| no spinning (50 µs sleep) | 71.7 / 193 µs | 0.50 / 2.88 µs | 167.9 / 385 µs |
| no pinning | 1.89 / 26.1 µs | 0.15 / 1.50 µs | 31.2 / 168 µs |
| no conflation | 1.95 / 33.8 µs | 0.16 / 1.76 µs | 37.9 / 184 µs |
| `-O3` | 1.95 / 31.2 µs | 0.15 / 1.57 µs | 35.8 / 233 µs |

Segment breakdown, baseline vs exchange-spin (run 2, p50 / p99 ns):

| segment | baseline | exchange spin |
|---|---|---|
| T2−T1 md_q hand-off | 623 / 37,887 | 623 / 18,943 |
| T3−T2 book | 527 / 4,223 | 559 / 3,519 |
| T5−T4 reconcile + risk + push | 1,631 / 4,223 | 1,567 / 3,903 |
| T6−T5 order_q hand-off | 655 / 58,367 | 503 / 27,135 |
| **T7−T6 OUCH encode + `send()`** | **20,991 / 79,871** | **9,983 / 50,175** |

Where the time goes: the trading logic (T1→T6) is ~3–4 µs at p50; the loopback TCP `send()` is
10–21 µs — the kernel does the receiver's TCP processing (and, when the exchange sleeps in
`epoll_wait`, the wake-up IPI, which is expensive in a VM) in the sender's context. That is exactly
the cost kernel bypass removes in production.

### Live demo (all processes, 1 % loss, 2 clients)

Dashboard / `./demo.sh report` during a demo run: internal tick-to-trade p50 ≈ 19–25 µs, p99 ≈
110–150 µs; T1 decode p50 0.2 µs; exchange-observed reaction p50 ≈ 140 µs (includes the relay hop
and both loopback legs). Gap recovery p99 at 1 % loss: tens of ms when re-requests hit the
exchange's rate limit (see DD-21), sub-ms otherwise. Snapshot of ~1,000 orders: built in ~0.1 ms
by the exchange, loaded in ~1 ms by the client.

### Queue hand-off (Step 6.2, `bench_spsc 2000000 2 4`)

| queue | mode | items/s | p50 | p99 | p99.9 |
|---|---|---:|---:|---:|---:|
| (a) SpscRing | latency (paced, 1 item / 2 µs) | — | **89 ns** | **2.4 µs** | 135 µs |
| (b) mutex + condvar + deque | latency | — | 3.0 µs | 6.7 ms | 10.7 ms |
| (c) mutex + busy-poll | latency | — | 471 ns | 39.9 µs | 217 µs |
| (a) SpscRing | throughput | **37.5 M/s** | (queueing) | | |
| (b) mutex + condvar + deque | throughput | 5.7 M/s | | | |
| (c) mutex + busy-poll | throughput | 6.1 M/s | | | |

Throughput-mode latencies measure queueing behind a full ring, not hand-off, so they are omitted.
The tail is the story: waking a sleeping consumer is a kernel operation (milliseconds at p99 in a VM).

## Live vs sim (Step 9.4)

`scripts/live_vs_sim.sh 60`: live client on the clean feed while capturing it, then the backtester
on that capture with the same config.

| | |
|---|---|
| live decisions / sim decisions | 3,766 / 7,488 (sim evaluates per message; live conflates per batch) |
| compared before the first live fill | 9 — 4 identical (44 %) |
| whole run, for context | 2,842 / 3,766 identical (75.5 %) |

The live client fills within its first few quotes, so the "before first fill" window is tiny. The
main source of difference is structural and worth saying out loud: in sim the live client's *own*
quotes are in the recorded feed as somebody else's orders, so the imbalance (which excludes own
size live, DD-46) differs from the first quote onward; after that, positions — and the inventory
skew — differ. Conflation timing and the constant 30 µs latency model add smaller differences.

## Reproduce

```
make -j8 && make test
tests/golden/run_golden.sh
bash tests/integration/test_replay_identical.sh 15
bash tests/integration/test_relay_droplog.sh 30
bash scripts/drill_run.sh
bash scripts/run_experiments.sh
build/release/bin/bench_components run/bench.cap      # after gen_capture --seed 7 --seconds 120 --rate 20000
build/release/bin/bench_spsc 2000000 2 4
bash scripts/rate_sweep.sh
bash scripts/live_vs_sim.sh 60
```
