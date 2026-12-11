# TickToTrade — Design

Every design decision (DD) from the build plan, as implemented. Where the implementation differs
from the plan, or a decision was refined after measurement, the entry says **what changed and why**.

## Coding rules (hot path = packet received → order on the wire)

1. No heap allocation after start-up — pools, fixed rings, pre-sized hash maps. Proven by a
   counting `operator new` build (`BUILD=allocheck`, Step 8.5).
2. No locks — threads talk only through SPSC rings and a seqlock.
3. No system calls on T2 (the trading thread). T1 and T3 own the sockets.
4. No exceptions on the hot path (enums/`bool` results). Exceptions only at start-up (config).
5. No virtual calls in tight loops — templates everywhere (`MatchingEngine<Sink>`,
   `Sequencer<Env>`, `TradingCore<Sink>`, `Gateway<Env>`, ITCH/OUCH visitors).
6. No formatted logging on the hot path — 64-byte binary records to a per-thread ring.
7. Integer prices only (`uint32_t`/`int64_t`, 1/10000 $). `double` only for signals.
8. Fixed-width integers on the wire.

---

## Protocols and parsing

**DD-01 Multicast in 239.192.0.0/14, TTL ≤ 1.** Organisation-local scope, can't collide with
anything public; TTL 1 + loopback interface keeps packets on the machine. On this WSL2 machine
loopback multicast worked without `ip link set lo multicast on`; `scripts/setup_host.sh` does it
where needed.

**DD-02 C++20, GCC 13, Linux (WSL2).** `std::span`, concepts (`requires` in the visitor
dispatch), `[[likely]]`-style code. `__builtin_bswap*` instead of `std::byteswap` (C++23).

**DD-03 No third-party libraries in the trading path.** Standard library + POSIX only. Tests
use a ~100-line homemade framework (`common/test.h`).

**DD-04 `memcpy` at fixed offsets, never `reinterpret_cast` to packed structs.**
`common/endian.h`: `load_be16/32/48/64` = `memcpy` + byte swap; compiles to one load + `bswap`.
Strict-aliasing safe and alignment safe.

**DD-05 CMake + ctest, with a Makefile fallback.** `CMakeLists.txt` is the CI build. The machine
this was developed on had no cmake (and no sudo), so the Makefile is fully featured: build types
`release | debug | sanitize | tsan | allocheck`, `make test` runs every test binary, and TSan runs
under `setarch -R` (newer kernels need ASLR off for TSan).

**DD-06 TSC for measuring, `CLOCK_REALTIME` for protocol timestamps.** `TscClock` calibrates
against `CLOCK_MONOTONIC_RAW` (200 ms) and converts with an integer multiply-shift. Calibration
error on this machine: < 0.01 % over 1 s (test `tsc_calibration_within_1pct`). Variables are
named `tsc_*` / `ns_*`.

**DD-07 FakeClock from day 1.** The engine takes `now_ns` as an argument; the sequencer,
trading core and backtester take `now` explicitly. That is what made Stage 9 (byte-identical
replay, backtester) possible without rewrites.

**DD-08 Log-bucket histogram.** 16 sub-buckets per power of two, 672 buckets, values to 4.8 h.
Reports bucket midpoints: measured error ≤ 3 % vs exact sort on 10⁶ samples (bound 6 %).
Counters are relaxed atomics written by one owner, so the stats thread reads them race-free.

**DD-09 Fixed capacity chosen at start-up.** Pools, `FlatHashMap` (no rehash; insert fails at
75 % load), rings. *Refined by OPT-01:* capacities are sized to the **working set**, not the
theoretical maximum — an order-ref table sized for 1 M orders (32 MB) was 37 % slower than one
sized for 64 K (2 MB) because it missed cache. Full = reject + count, never grow.

**DD-10 Binary log records formatted off-thread.** `{tsc, level, event, 6×u64}` = 64 bytes per
record, one SPSC ring per thread, logger thread formats with an `event_id → format` table.
Full ring = dropped + `dropped_logs` counter.

**DD-11 Templated visitor decoders.** `itch::decode(p, len, handler)` switches on the type byte
and calls `handler.on(const T&)` only if the handler has that overload (`if constexpr
(requires {...})`), otherwise skips. No variant copy, no virtual call. Measured: 76–79 M msg/s
decode-only on one core.

**DD-12 Normalize at the edge.** T1 decodes ITCH once into a 64-byte `MdEvent`; T2 never sees
bytes. The decoder also understands Nasdaq's `F` (add with MPID) and `C` (executed with price)
so the same book builder runs on real Nasdaq files (Step 10.5).

**DD-13 ≤ 1,400-byte UDP payloads.** No IP fragmentation (one lost fragment loses the datagram).

**DD-14 Fixed-length OUCH-lite.** Simplified from OUCH 4.2 — **not byte-compatible with
production OUCH** (real OUCH 5.0 has variable appendages).

**DD-15 Fake ticker names** (ALPHA … HOTEL).

## Exchange

**DD-16 Engine = pure function of inputs + clock.** `MatchingEngine<Sink>` gets
`(session, OUCH message, now_ns)` and emits `sink.pub(ITCH)` / `sink.priv(session, OUCH)`. It is
reused unchanged by the live exchange, the journal replayer, the synthetic-capture generator and
the unit tests. *Implementation note:* the plan maps "engine events → ITCH" as a separate step;
here the engine emits ITCH structs directly through the sink (one fewer layer; the mapping table
of Step 2.3 is tested row by row in `test_engine.cpp`).
Matching: price-time FIFO per price level (intrusive list in a `Pool<Order>`, `std::map` levels —
correct first; the exchange is not the measured hot path). Self-trade: cancel newest (`C` reason
`S`). Replace loses priority. **Refinement:** a replace whose new price is *marketable* is
published as `D` (old) + executions + `A` (remainder) rather than `U`, so the public book is never
momentarily crossed. Cancels and cancel-all are rejected (`H`) once the market is closed — found
in integration: agents' post-close cancels changed the books after the end-of-day hashes.

**DD-17 One publication order = engine order.** Sequence numbers are assigned the moment a
message is created, on one thread. Property test: 10⁶ random orders, books rebuilt from the ITCH
stream equal the engine's after every order; entered = 2×executed + cancelled + resting.

**DD-18 Single-threaded exchange.** epoll (level-triggered), all sockets non-blocking, per-session
output buffers, slow consumer (> 4 MB queued) disconnected. Production answer: shard by symbol.
*Added:* `exchange_spin=1` (busy-poll) — see OPT-07: on loopback the *sender's* `send()` pays
for waking a sleeping receiver.

**DD-19 Flush at end of burst.** Messages accumulate in a `PacketBuilder` and go out when the
packet is full or when the current epoll wake-up has been fully processed. Zero added latency
when quiet, natural batching under load (≈2 msgs/packet at demo rates).

**DD-20 Silence for out-of-window re-requests.** One recovery path: timeout → retry → snapshot.

**DD-21 Rate-limit re-requests** (token bucket per requester). *Tuned:* the plan's example of
20/s is below the gap rate a client sees at 1 % loss on this feed (≈24 gaps/s), so the demo uses
100/s, burst 100. The client side was also fixed (see DD-26).

**DD-22 Snapshot built in the exchange loop.** Consistent by construction with `next_seq − 1`.
Measured cost: ~0.1 ms for ~1,000 resting orders (exchange log, `snapshot ... built in N us`).

**DD-23 Separate fault-injecting relay.** drop / burst / reorder / dup / delay / blackout, seeded,
live-configurable, logs every dropped `(seq, count)`. *Note:* `burst p len` with `p ≥ 1` is a
one-shot burst (that is what the `burst` drill uses).

## Market simulator

**DD-24 Hidden fair value drives agents.** Correlated random walk (market factor × β + idio),
volatility in basis points per ms, weak mean reversion, jumps.

**DD-25 Agents are real network clients.** 47 SoupBinTCP sessions (4 market makers, 30 noise,
8 momentum, 4 informed, 1 whale), Poisson arrivals, seed × 1000 + id RNGs. They read the clean
feed through the client's own `FeedHandler` + `BookBuilder`. Determinism is only claimed in
replay mode.

## Feed handler

**DD-26 Never apply out of sequence.** Pending buffer = ring of 65,536 slots indexed by
`seq & mask`, tagged with the full sequence number. **Changed after the first integration run:**
the plan sizes a re-request "up to the first message we already hold". Under steady 1 % loss the
client saw ~24 small holes/s, one request each, which exceeded the exchange's re-request limit;
the client fell further behind and never caught up. Now one request covers
`[first missing, last missing]` within `max_request` (duplicates are dropped for free).
Gaps that the retry path gives up on are counted as `gaps_to_snapshot` (they're resolved by the
snapshot), so "unrecovered gaps" means genuinely open gaps.

**DD-27 Stale book → no trading.** **Refined:** a gap is normally closed in well under a
millisecond, and pulling quotes for every one (+500 ms cool-down) meant never quoting at 1 % loss.
Now: during a gap or staleness T2 **holds** (no new orders, no requotes, risk check 2 fails) and
only **pulls** quotes if the condition outlives `pull_grace_ms` (5 ms). Snapshot/reset, kill,
gateway down and market close still pull immediately. "Cancel first, then recover" still holds
for anything longer than the grace period (blackout drill: STALE → pulled within 600 ms).

**DD-28 Bounded pending buffer → snapshot.** 65,536 messages; beyond that, snapshot.

**DD-29 Join the feed before the snapshot.** The sequencer adopts the session on the first packet
(heartbeats every 250 ms) and buffers while the snapshot loads; messages below the snapshot's
`next_seq` are ignored, the rest drained, any hole between snapshot and buffer re-requested.
*Added:* `start_from_seq1` — when replaying a capture from the very start of a session no
snapshot is needed (used by the latency harness).

**DD-30 Order-level (MBO) book.** `FlatHashMap<ref → Pool<BookOrder>>`; per side a sorted array of
price levels with the **best at the back** (O(1)-ish updates near the touch, binary search
otherwise). *Changed from the plan's price-indexed ladder:* real Nasdaq data has sub-dollar ticks
and $0–$100k prices, which a fixed ladder can't cover; the sorted array handles any price.

## Threads

**DD-31 Release/acquire, not seq_cst. DD-32 head and tail on separate cache lines. DD-33 cached
copy of the other side's index. DD-34 64-bit never-wrapping counters masked by N−1.**
`common/spsc_ring.h` is the plan's 25 lines. Stress-tested with 2×10⁷ items (N=4096) and 2×10⁶
with N=2 and N=4, under TSan too. Handoff latency p50 89 ns vs 3 µs for mutex+condvar (RESULTS).

**DD-35 Single-writer principle.** T1 owns sequencing/sockets; T2 owns books, strategy,
positions, risk, kill switch; T3 owns the SoupBinTCP session; T4 the log file; T5 the stats shm.
Cross-thread needs are messages (rings) or single-writer atomics (`feed_broken`, stats counters).

**DD-36 Books + strategy on T2.** T1 only decodes, so it never falls behind the network.

**DD-37 Positions only from private fills.** OUCH `Executed` → `Positions::on_fill`. Verified at
end of day against the exchange's per-session record (`verify` → RECONCILED).

**DD-38 Written queue-full policy per queue.**
| queue | if full | 
|---|---|
| `md_q` T1→T2 (16 K) | T1 marks the feed **broken** (atomic → T2 stops trading immediately), keeps sequencing, waits until T2 has drained the queue below 25 %, then resyncs via snapshot (≥ 500 ms apart). **Changed after the `slow` drill:** resyncing *immediately* caused a snapshot storm (2,050 snapshots) because the snapshot itself overflowed the still-full queue. |
| `order_q` T2→T3 | order rejected internally (`queue_full` risk counter); never blocks T2 |
| `exec_q` T3→T2 | must never happen (65 K deep); if it does → kill switch |
| log rings | record dropped, `dropped_logs` incremented |

**DD-39 Busy-spin hot threads, pinned to separate physical cores** (2/4/6 and 8/10/12 per
`lscpu -e`). `client_spin=0` switches to a 50 µs sleep; see OPT-04 for the cost. `isolcpus` /
`nohz_full` are not available in WSL2.

**DD-40 Seqlock stats.** One `SeqlockBlock<StatsBlob>` in POSIX shm per process, written every
250 ms by the stats thread. *Added:* the blob is **self-describing** — the writer writes slot names
to `/dev/shm/<name>.schema`, so the Python dashboard never hand-mirrors a C++ layout.

## Orders, risk, strategy

**DD-41 Sequenced replay + cancel-on-disconnect.** The gateway logs in with
`requested_sequence = next_expected`; replayed messages already processed are skipped. A fresh
client process logs in at 1 and rebuilds its orders/positions from the day's replay (unknown
tokens are adopted; token ids start from a time-derived base so a restart never reuses one).
*Found while building the restart drill:* a different session id in Login Accepted means the
exchange restarted — the client now resets its sequence and drops all orders of the old session
(otherwise every new message would have been skipped as a "duplicate").
Running the `restart-exchange` drill end to end found two more problems, both fixed: dropping
the old session's orders looped forever after the double-free fix (now a dedicated
`OrderManager::force_cancel`, with a regression test), and T1 never re-sent end-of-session after a
session change. The drill now SIGKILLs the exchange (a crash, not a graceful end of day), and
`demo.sh stop` escalates to SIGKILL if a process ignores SIGINT for 5 s, so one hung process can't
poison later runs.

**DD-42 Exchange acks are the only truth.** `constexpr` state matrix; every illegal transition
is counted and unit-tested (all 100 state×event pairs). Races handled: fill after cancel, no ack in
500 ms → UNKNOWN, cancel rejected after a fill. **Bug found in integration:** that last race
(Filled + Rejected, a legal self-loop) retired the order twice, double-freed a pool slot and
crashed the client under load. Fixed (retire only on *entering* a terminal state), regression
test added, and `Pool::free` now ignores and counts double frees.

**DD-43 Desired-state strategy output.** `compute_quotes()` returns `{bid px/qty, ask px/qty}`;
the reconciler decides new/cancel/replace per side, with at most one working quote per side.
Kill switch = desired state empty.

**DD-44 Re-quote hysteresis.** Replace only if price moved ≥ 1 tick or size > 20 %, and the quote
has lived ≥ `min_quote_life`. *Tuned:* 1 ms flooded the per-symbol rate limit (8,234 risk rejects
in 15 s) because the mid flickers every millisecond at demo rates; the demo uses 20 ms. The golden
test pins its own config (1 ms) so demo tuning never changes it.

**DD-45 Deliberately simple strategy.** "I didn't try to find alpha. I built the machinery an
alpha runs on, and measured it." The PnL is not a result.

**DD-46 Recognise own orders on the feed.** OUCH `Accepted.ref` = ITCH `A.ref`. Own resting size
is subtracted from the imbalance; queue position = shares at our price with a lower ref (refs
increase in time). If the ITCH `A` arrives before the OUCH ack the position is approximated as
"everyone else at the level is ahead".

**DD-47 Synchronous risk on T2.** 11 checks, cheapest first. Measured 6.3 ns per check (all pass).

**DD-48 Worst-case exposure.** Position + every open buy (or − every open sell) + this order;
a pending replace counts both the old and the new order.

**DD-49 Two-level stop.** Pull quotes (automatic, grace + cool-down) vs hard kill (daily loss,
reject rate, overfill, exec_q full, position breach, gateway down > 10 s, manual) — manual reset
only. Measured: manual kill → all orders cancelled within 0.5 s in the drill (the dashboard shows
the exact `kill_done_ms`).

## Measurement and determinism

**DD-50 Several precisely defined latency numbers** (see RESULTS.md): internal tick-to-trade
T7−T0, kernel-to-user, per-segment T1…T7, exchange-observed reaction time.

**DD-51 Journal inputs (event sourcing).** Every inbound event (OUCH bytes, session creation,
cancel-all, start/end of day) with the exact `now_ns` the engine saw, via an SPSC ring to a writer
thread. `exchange --replay` reproduces the live ITCH stream **byte-identically** (71,334/71,334
messages; `tests/integration/test_replay_identical.sh`).

**DD-52 Same code live and sim.** The backtester runs the same `Sequencer` and `TradingCore`;
only `OrderSink` (SimExchange) and the clock change. SimExchange limits: no market impact (our
orders don't change the recorded flow), simplified queue model (cancels spread evenly, executions
consume the queue ahead of us), constant latency (30 µs), marketable orders take displayed size
level by level without depleting it.

**DD-53 Unicast transport fallback.** A feed address outside 224/4 is unicast: the publisher
sends the same packets to a list of addresses; receivers bind instead of joining. No protocol
code changes.

## What production would do (and this demo can't on a laptop)

* **Kernel bypass** (Solarflare/AMD Onload, DPDK, ef_vi): removes the ~2–4 µs kernel-to-user and
  the 15–30 µs loopback `send()` measured here.
* **FPGA feed handlers / order entry** for sub-microsecond tick-to-trade.
* **`isolcpus`, `nohz_full`, IRQ affinity**, huge pages, `mlockall`.
* **A/B feed arbitration**: two relays with independent loss, take the first copy of each seq.
* **Shard the exchange by symbol** with one feed per shard; hardware timestamps (PTP).
