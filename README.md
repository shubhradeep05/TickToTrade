# TickToTrade

A working miniature of a real electronic trading stack, built from scratch in C++20 with no
third-party libraries: an exchange with a price-time matching engine, its **Nasdaq
TotalView-ITCH 5.0** market-data feed over **MoldUDP64 multicast** (with retransmission and a
GLIMPSE-style snapshot service), **SoupBinTCP** order entry with an OUCH-4.2-style protocol, a
fault-injecting network relay, 47 simulated traders, and a trading client that rebuilds
order-level books, survives packet loss and late joins, runs a market-making strategy behind 11
pre-trade risk checks, and measures every microsecond from packet to order. Fake traders, real
wire formats — the same feed handler also reads real Nasdaq historical ITCH files.

## Architecture

```
                                     ┌──────────────────────────────────────────────┐
                                     │           EXCHANGE  (1 thread, epoll)        │
 ┌──────────────┐  SoupBinTCP/OUCH   │  OrderPort ─► checks ─► MatchingEngine       │
 │ AGENT SIM    │───────────────────►│     ▲ sequenced replies        │ ITCH        │
 │ 47 traders,  │◄───────────────────│  SessionStore (replay)   MoldPublisher ──────┼─► 239.192.1.1:30001 (A)
 │ 47 sessions  │   fills, acks      │  RetransmitStore ◄────────────┘              │
 └──────┬───────┘                    │  ReRequestServer (UDP 30300), Snapshot (TCP 30200)
        │ clean feed A               │  Journal (inputs → byte-identical replay), Control (UDP 30900)
        │                            └──────────────────────────────────────────────┘
        │                                 multicast A ──► LOSSY RELAY (drop/burst/reorder/dup/delay/blackout)
        │                                                        │ multicast B 239.192.1.2:30002
 ┌──────▼────────────────────────────────────────────────────────▼──────────────────────────┐
 │ TRADING CLIENT  T1 net (pinned, spin): recvmmsg → Sequencer (re-request / snapshot) → decode │
 │                   │ md_q (SPSC)                                                             │
 │                 T2 trading (pinned, spin): order-level books → strategy → 11 risk checks    │
 │                   │ order_q (SPSC)          ▲ exec_q (SPSC)  positions from private fills   │
 │                 T3 gateway (pinned, spin): SoupBinTCP session, OUCH, reconnect + replay     │
 │                 T4 logger (binary records)   T5 stats (seqlock shm) + control port          │
 └──────────────────────────────────────────────┬─────────────────────────────────────────────┘
                                                │ shared memory
                                         DASHBOARD (Python curses)
```

## What is real and what is fake

| Part | Real or fake? | Detail |
|---|---|---|
| Market-data messages | **Real** | Nasdaq TotalView-ITCH 5.0 byte layouts (S R A F E C X D U P) |
| Market-data transport | **Real** | MoldUDP64 over UDP multicast: heartbeats, end-of-session, re-request |
| Snapshot / late join | Modelled | GLIMPSE-like over SoupBinTCP: every resting order, then "continue from seq N" |
| Order-entry session | **Real** | SoupBinTCP framing, login, heartbeats, sequenced replay after reconnect |
| Order-entry messages | Simplified | "OUCH-lite": fixed-length, modelled on OUCH 4.2 (not byte-compatible) |
| Matching | **Real rules** | price-time priority, limit + IOC, cancel, replace (loses priority), self-trade prevention, collars |
| Traders and prices | Fake | 47 agents on a seeded correlated random-walk fair value |
| Network | Fake but realistic | loopback multicast + seeded fault injector |
| Hardware | Your PC | WSL2, no kernel bypass (see DESIGN.md, "what production would do") |

## Quick start (Linux / WSL2, GCC 11+, Python 3)

```bash
make -j8 && make test           # build everything, run all unit/component tests
./demo.sh start                 # exchange, relay (1% loss), agents, client A, client B (+30 s), dashboard
./demo.sh drill blackout        # (another terminal) loss5 burst blackout late disconnect kill slow restart-exchange
./demo.sh stop && ./demo.sh verify   # end of day: book hashes MATCH, positions RECONCILED -> PASS
```

## Headline results

See [docs/RESULTS.md](docs/RESULTS.md) for the environment, exact commands, and every table.

| What | Result |
|---|---|
| Book correctness under 1 % loss, bursts, blackout, late join, reconnect | 8/8 book hashes MATCH vs exchange, positions RECONCILED, 0 unrecovered gaps (`scripts/drill_run.sh`) |
| Journal replay | 71,334 / 71,334 ITCH messages byte-identical |
| Feed handler throughput (one core) | 11.0 M msg/s full pipeline; decode + book 20.9 M msg/s |
| Real Nasdaq ITCH 5.0 (30 Jan 2019, to 10:38) | 86.2 M messages, 8,714 symbols, 1.62 M peak resting orders, 0 unknown refs, 3.0 M msg/s |
| Internal tick-to-trade (T7−T0, replay, p50 / p99) | 32 / 176 µs; 20 / 80 µs with the exchange busy-polling (OPT-07) |
| SPSC hand-off vs mutex+condvar (p50 / p99) | 89 ns / 2.4 µs vs 3.0 µs / 6.7 ms |
| Pre-trade risk (11 checks) | 6.3 ns |
| Hot-path heap allocations while trading | 0 (counting allocator build) |

Measured on a laptop inside WSL2 (i5-12500H), all processes on one machine; the loopback TCP
`send()` alone is 10–21 µs of the tick-to-trade — that is what kernel bypass removes in production.

## Documents

* [docs/DESIGN.md](docs/DESIGN.md) — all 53 design decisions, including what changed after measurement and the bugs integration testing found.
* [docs/RESULTS.md](docs/RESULTS.md) — every number, with the command that produced it.
* [docs/OPTIMISATION_LOG.md](docs/OPTIMISATION_LOG.md) — every performance experiment, including the ones that failed.
* [TickToTrade_PLAN.md](TickToTrade_PLAN.md) — the build plan this implements.

## Layout

```
common/    endian, clocks (TSC + FakeClock), histogram, pool, flat hash map, token bucket, SPSC ring,
           seqlock, async logger, config, stats shm, alloc check
protocol/  itch.h moldudp64.h soupbintcp.h ouch_lite.h snapshot.h
net/       socket wrappers (multicast/unicast UDP, non-blocking TCP)
exchange/  matching_engine.h, retransmit_store.h, journal.h, capture.h, exchange.cpp
sim/       agent_sim, lossy_relay, moldcap (capture + gap checker), replayer, gen_capture
client/    sequencer, feed_handler, book_builder, strategy, risk, order_manager, positions,
           soup_client, gateway, trading_core, sim_exchange, client.cpp, backtest.cpp
tools/     itchdump, capcompare, itch_file_reader, ctl, verify.py, latency_report.py,
           compare_decisions.py, bench_spsc, bench_components
dashboard/ dashboard.py (curses, stdlib only)
tests/     unit/ component/ integration/ golden/
```
