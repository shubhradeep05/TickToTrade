# TickToTrade: Build Plan for a Realistic Low-Latency Trading System (Demo Edition)

> A complete, standalone, step-by-step plan to build a working miniature of a real electronic
> trading stack: an exchange, its market-data feed, a trading firm's feed handler, strategy,
> risk checks and order gateway. It uses **fake traders but real wire formats**, so you can
> show an interviewer that you understand how the real thing works, down to the bytes.

---

## Table of contents

- [0. How to use this document](#0-how-to-use-this-document)
- [1. What you are building](#1-what-you-are-building)
- [2. System architecture](#2-system-architecture)
- [3. Wire protocol reference (byte layouts)](#3-wire-protocol-reference-byte-layouts)
- [4. Repository layout and coding rules](#4-repository-layout-and-coding-rules)
- [Stage 0: Foundations](#stage-0-foundations)
- [Stage 1: Wire protocol library](#stage-1-wire-protocol-library)
- [Stage 2: Exchange core](#stage-2-exchange-core)
- [Stage 3: Market data distribution](#stage-3-market-data-distribution)
- [Stage 4: The fake market (agent simulator)](#stage-4-the-fake-market-agent-simulator)
- [Stage 5: Feed handler and book builder](#stage-5-feed-handler-and-book-builder)
- [Stage 6: Threads and lock-free queues](#stage-6-threads-and-lock-free-queues)
- [Stage 7: Strategy, risk and order gateway](#stage-7-strategy-risk-and-order-gateway)
- [Stage 8: Measurement and optimisation](#stage-8-measurement-and-optimisation)
- [OPT-03  Batch receive with recvmmsg](#opt-03--batch-receive-with-recvmmsg)
- [Stage 9: Determinism, backtesting and CI](#stage-9-determinism-backtesting-and-ci)
- [Stage 10: The demo](#stage-10-the-demo)
- [16. Testing strategy (all stages)](#16-testing-strategy-all-stages)
- [17. Environment setup and troubleshooting](#17-environment-setup-and-troubleshooting)
- [18. CV bullets and interview map](#18-cv-bullets-and-interview-map)
- [19. Design decision index](#19-design-decision-index)
- [20. Glossary](#20-glossary)
- [21. References](#21-references)

---

## 0. How to use this document

* **Work top to bottom.** Every stage depends on the ones before it.
* Each **step** has the same parts:
  * **Build**: what to write, including the small details that are easy to miss.
  * **Design decision** (marked **DD-xx**): the options, what we chose, *why*, and what it costs us.
    These are what interviewers probe. If you can explain every DD in this file, you understand the system.
  * **Pitfalls**: bugs people commonly hit.
  * **Done when**: the test that must pass before you move on. Never skip it.
  * **Interview angle**: the question this step prepares you for.
* Effort sizes (rough, assuming evenings and weekends): **S** ≈ 1–3 days, **M** ≈ 3–7 days, **L** ≈ 1–3 weeks.
* **Stop points:** after **Stage 5** you already have a strong demo (realistic feed + loss + recovery).
  Stages 6–10 make it excellent.
* Keep three living documents in `docs/` from day one:
  * `DESIGN.md`: copy each DD in here and update it when you change your mind (and say why you changed it).
  * `RESULTS.md`: every number you will ever put on a CV, with the command that produced it.
  * `OPTIMISATION_LOG.md`: every performance experiment, including the ones that failed.

> **Golden rule:** if a number is on your CV, there's a file in `RESULTS.md` showing how you measured it,
> on what machine, with what settings. Interviewers *will* ask.

---

## 1. What you are building

### 1.1 The one-line pitch

*A miniature exchange publishes a Nasdaq-format market-data feed over UDP multicast. A trading
client rebuilds the order books, survives packet loss, runs a market-making strategy behind
pre-trade risk checks, and sends orders back over a Nasdaq-style order-entry protocol, with
every microsecond measured and every run reproducible.*

### 1.2 The realism principle: what is real and what is fake

| Part | Real or fake? | Detail |
|---|---|---|
| Market-data message format | **Real** | Nasdaq TotalView-ITCH 5.0 byte layouts (subset) |
| Market-data transport | **Real** | MoldUDP64 over UDP multicast, with heartbeats, end-of-session and re-request |
| Snapshot / late-join service | **Modelled** | On Nasdaq GLIMPSE: a TCP snapshot of every resting order, then "continue from sequence N" |
| Order-entry session layer | **Real** | SoupBinTCP framing, login, heartbeats, sequenced replay after reconnect |
| Order-entry messages | **Simplified** | "OUCH-lite": fixed-length messages modelled on Nasdaq OUCH 4.2 |
| Matching rules | **Real** | Price-time priority, limit + IOC orders, cancel, replace (loses priority) |
| Traders and prices | **Fake** | Simulated agents on a seeded random-walk "fair value" |
| Network | **Fake but realistic** | Loopback multicast + a fault injector (drops, bursts, reordering, duplicates, delay) |
| Hardware | **Your PC** | No kernel bypass and no FPGA, but they're discussed in `DESIGN.md` as "what production would do" |

**Why this matters:** because the formats are real, your feed handler can also read **real Nasdaq
historical ITCH files** (Stage 10, step 10.5). That proves the demo isn't a toy.

### 1.3 What "done" looks like

Running `./demo.sh start` launches:

* 1 exchange (8 fake symbols),
* 1 agent simulator (≈50 fake traders generating 10k–200k messages/second),
* 1 "lossy relay" that drops 1% of market-data packets,
* 2 trading clients (one joins 30 seconds late),
* 1 live terminal dashboard.

The dashboard shows books, gap/recovery counters, tick-to-trade percentiles, positions, PnL and risk
events. You can trigger **failure drills** live (`./demo.sh drill <name>`) and the system recovers.
At the end, `./demo.sh verify` proves:

* every client's books match the exchange,
* every position reconciles,
* and nothing crossed or leaked.

---

## 2. System architecture

### 2.1 Process and thread diagram

```
                                       ┌──────────────────────────────────────────────┐
                                       │             EXCHANGE  (1 thread, epoll)      │
  ┌──────────────┐  SoupBinTCP/OUCH    │                                              │
  │ AGENT SIM    │────────────────────►│  OrderPort ──► Risk(exch) ──► MatchingEngine │
  │ (1 thread,   │◄────────────────────│     ▲  sequenced replies         │ events    │
  │ 50 sessions) │   fills, acks       │     │                            ▼           │
  └──────┬───────┘                     │  SessionStore(replay)   ItchEncoder          │
         │ clean feed                  │                           │ seq numbers      │
         │ (multicast A)               │                           ▼                  │
         │                             │                      MoldPublisher ──────────┼──► multicast A
         │                             │   RetransmitStore ◄──────┘                   │    239.192.1.1:30001
         │                             │        ▲                                     │
         │                             │   ReRequestServer (UDP 30300) ◄──────────────┼── unicast requests
         │                             │   SnapshotServer  (TCP 30200)  ◄─────────────┼── late joiners
         │                             │   Journal (inbound log, for replay)          │
         │                             │   ControlPort (UDP 30900, admin text cmds)   │
         │                             └──────────────────────────────────────────────┘
         │                                      multicast A
         │                                           │
         │                             ┌─────────────▼───────────────┐
         │                             │  LOSSY RELAY (fault inject) │──► multicast B 239.192.1.2:30002
         │                             └─────────────────────────────┘
         │                                           │
┌────────▼──────────────────────────────────────────▼───────────────────────────────────────┐
│ TRADING CLIENT (one process per firm)                                                      │
│                                                                                            │
│  T1 NET THREAD (pinned)          T2 TRADING THREAD (pinned)        T3 GATEWAY THREAD       │
│  recv multicast B ──┐            ┌──► BookBuilder (per symbol)     SoupBinTCP client        │
│  recv recovery  ────┼─Sequencer  │    Signal + Strategy            OUCH encode/decode      │
│  snapshot client ───┘  │ decode  │    PreTradeRisk + KillSwitch    heartbeats, reconnect   │
│                        ▼         │    Positions/PnL (owner)        order state machine     │
│                  [SPSC md_q] ────┘         │  [SPSC order_q] ──────────►│                    │
│                                            ◄──────[SPSC exec_q]─────────┘                   │
│  T4 LOGGER THREAD ◄── one SPSC per thread (never write files on the hot path)              │
│  T5 STATS/CONTROL THREAD: publishes stats snapshot (seqlock shm) + listens for commands    │
└────────────────────────────────────────────────────────────────────────────────────────────┘
                                            │ stats (shared memory)
                                     ┌──────▼──────┐
                                     │ DASHBOARD   │ (Python, curses)
                                     └─────────────┘
```

### 2.2 Ports and addresses (put these in one config file)

| What | Protocol | Address |
|---|---|---|
| Clean market-data feed | UDP multicast | `239.192.1.1:30001` |
| Lossy market-data feed (after relay) | UDP multicast | `239.192.1.2:30002` |
| Order entry (OUCH-lite over SoupBinTCP) | TCP | `127.0.0.1:30100` |
| Snapshot (GLIMPSE-like over SoupBinTCP) | TCP | `127.0.0.1:30200` |
| MoldUDP64 re-request server | UDP unicast | `127.0.0.1:30300` |
| Admin/control ports | UDP unicast, text | `127.0.0.1:30900+` (one per process) |

**DD-01: Multicast range `239.192.0.0/14`.**
That's the "organization-local scope" block, meant for private use, so it never collides with anything
public. TTL is 0 or 1, so packets can't leave the machine.

### 2.3 The four data flows to remember (memorise these for interviews)

1. **Order path:** strategy → risk → gateway → TCP → exchange order port → matching.
2. **Public market-data path:** matching → ITCH encode → sequence number → MoldUDP64 packet → multicast → every client.
3. **Private execution path:** matching → OUCH Executed → SoupBinTCP sequenced message → that one firm.
4. **Recovery paths:**
   * small gap → MoldUDP64 re-request (UDP unicast);
   * big gap or late join → snapshot (TCP);
   * order-entry disconnect → SoupBinTCP login with "replay from sequence N".

**Key insight to say out loud:** the client learns about its own fill *twice*: privately (OUCH Executed)
and publicly (ITCH Order Executed). They arrive on different channels in no guaranteed order. **Positions
come from the private channel; books come from the public channel.** Never mix them up (DD-37).

---

## 3. Wire protocol reference (byte layouts)

All integers are **unsigned, big-endian** ("network byte order") unless stated. Alpha fields are ASCII,
left-justified, right-padded with spaces. Offsets are in bytes from the start of the message.

### 3.1 ITCH 5.0 (the subset we use)

**Common header (first 11 bytes of every message):**

| Offset | Length | Field | Notes |
|---|---|---|---|
| 0 | 1 | Message Type | letter, e.g. `A` |
| 1 | 2 | Stock Locate | per-day index of the symbol (0 for non-symbol messages) |
| 3 | 2 | Tracking Number | we always send 0 |
| 5 | **6** | Timestamp | nanoseconds since midnight (a 48-bit integer!) |

**Messages:**

| Type | Name | Total length | Body fields (after the 11-byte header) |
|---|---|---|---|
| `S` | System Event | 12 | Event Code (1): `O` start of messages, `S` start of system hours, `Q` start of market hours, `M` end of market hours, `E` end of system hours, `C` end of messages |
| `R` | Stock Directory | 39 | Stock (8), Market Category (1), Financial Status (1), Round Lot Size (4), Round Lots Only (1), Issue Classification (1), Issue Sub-Type (2), Authenticity (1), Short Sale Threshold (1), IPO Flag (1), LULD Tier (1), ETP Flag (1), ETP Leverage Factor (4), Inverse Indicator (1) |
| `A` | Add Order | 36 | Order Ref (8) @11, Side (1) @19 `B`/`S`, Shares (4) @20, Stock (8) @24, Price (4) @32 |
| `E` | Order Executed | 31 | Order Ref (8) @11, Executed Shares (4) @19, Match Number (8) @23 |
| `X` | Order Cancel | 23 | Order Ref (8) @11, Cancelled Shares (4) @19 |
| `D` | Order Delete | 19 | Order Ref (8) @11 |
| `U` | Order Replace | 35 | Original Ref (8) @11, New Ref (8) @19, Shares (4) @27, Price (4) @31 |
| `P` | Trade (non-cross) | 44 | Order Ref (8) @11, Side (1) @19, Shares (4) @20, Stock (8) @24, Price (4) @32, Match Number (8) @36. *Optional: only if you add hidden orders.* |

**Price:** 4-byte integer with **4 implied decimal places**. `$123.45` is sent as `1234500`.
With a $0.01 tick, every valid price is a multiple of 100.

**Important ITCH semantics (small details that matter):**

* `E` and `X` reduce an order. When remaining shares reach 0, **the order is gone**, even though no `D` is sent.
* `E` has no price: the execution price is the **resting order's** price. Your book already knows it.
* `U` replace: the old order disappears, and the new ref appears **at the back of the queue** with the **same side**.
* The aggressor (incoming order) never appears on the feed unless part of it **rests**. Then you see an `A` for the resting remainder only.
* Every message carries the Stock Locate, so you can route by symbol without a lookup on the order ref.

### 3.2 MoldUDP64 (market-data transport)

**Downstream packet** (exchange → multicast):

| Offset | Length | Field | Notes |
|---|---|---|---|
| 0 | 10 | Session | ASCII, e.g. `20261130A ` (changes if the exchange restarts) |
| 10 | 8 | Sequence Number | sequence of the **first** message in this packet; the next ones are implicitly +1, +2, … |
| 18 | 2 | Message Count | number of message blocks; `0` = **heartbeat**, `0xFFFF` = **end of session** |
| 20 | … | Message blocks | each = Length (2) + Message (Length bytes) |

**Request packet** (client → re-request server, unicast):

| Offset | Length | Field |
|---|---|---|
| 0 | 10 | Session |
| 10 | 8 | Sequence Number (first message wanted) |
| 18 | 2 | Requested Message Count |

The server answers with **normal downstream packets sent by unicast** to the requester's address and port.

* Sequence numbers start at **1** each session.
* A heartbeat carries the **next expected** sequence number. That's how a client discovers it missed the *last* packet before a quiet period.

### 3.3 SoupBinTCP (order-entry and snapshot session layer)

Every packet = **Packet Length (2, big-endian, counts the bytes AFTER this field)** + **Packet Type (1)** + payload.

| Direction | Type | Name | Payload |
|---|---|---|---|
| C→S | `L` | Login Request | Username (6), Password (10), Requested Session (10, blank = current), Requested Sequence Number (20, ASCII, right-justified, space-padded; `1` = from start, `0` = only new) |
| S→C | `A` | Login Accepted | Session (10), Sequence Number (20 ASCII): the sequence number of the **next** sequenced message the server will send |
| S→C | `J` | Login Rejected | Reason (1): `A` not authorised, `S` session not available |
| S→C | `S` | Sequenced Data | one higher-level message (OUCH-lite reply, or snapshot ITCH message) |
| C→S | `U` | Unsequenced Data | one higher-level message (OUCH-lite request) |
| S→C | `H` | Server Heartbeat | (none) |
| C→S | `R` | Client Heartbeat | (none) |
| S→C | `Z` | End of Session | (none) |
| C→S | `O` | Logout Request | (none) |
| S→C | `+` | Debug | free text (optional) |

**Timers:** send a heartbeat if you have sent nothing for **1 s**. Treat the link as dead if you have received
nothing for **15 s** (we use 3 s in the demo so drills are faster; make it configurable).

Sequenced messages have **no sequence number on the wire**. The client counts them from the number in Login Accepted.
That's why **after a reconnect the client asks for "next = last_seen + 1"** and the server replays what it missed.

### 3.4 OUCH-lite (our simplified order messages, modelled on OUCH 4.2)

**Inbound (client → exchange, inside SoupBinTCP `U`):**

| Type | Name | Len | Fields (offset) |
|---|---|---|---|
| `O` | Enter Order | 36 | Token (14) @1, Side (1) @15, Shares (4) @16, Stock (8) @20, Price (4) @28, Time-in-Force (4) @32: `0` = IOC, `99999` = Day |
| `X` | Cancel Order | 19 | Token (14) @1, Shares (4) @15 = **new intended total size**; `0` = cancel all |
| `U` | Replace Order | 37 | Existing Token (14) @1, New Token (14) @15, Shares (4) @29, Price (4) @33 |

**Outbound (exchange → client, inside SoupBinTCP `S`):**

| Type | Name | Len | Fields (offset) |
|---|---|---|---|
| `S` | System Event | 10 | Timestamp (8) @1, Event Code (1) @9: `S` start of day, `E` end of day |
| `A` | Accepted | 53 | Timestamp (8) @1, Token (14) @9, Side (1) @23, Shares (4) @24, Stock (8) @28, Price (4) @36, TIF (4) @40, Order Ref (8) @44, State (1) @52: `L` live, `D` dead |
| `U` | Replaced | 67 | same as Accepted (new token, new ref) + Previous Token (14) @53 |
| `E` | Executed | 40 | Timestamp (8) @1, Token (14) @9, Executed Shares (4) @23, Price (4) @27, Liquidity (1) @31: `A` added (maker), `R` removed (taker), Match Number (8) @32 |
| `C` | Canceled | 28 | Timestamp (8) @1, Token (14) @9, Decrement Shares (4) @23, Reason (1) @27: `U` user, `I` IOC remainder, `S` supervisory (kill), `D` disconnect |
| `J` | Rejected | 24 | Timestamp (8) @1, Token (14) @9, Reason (1) @23: `S` bad symbol, `Z` bad shares, `X` bad price, `D` duplicate token, `R` exchange risk limit, `H` halted, `T` unknown token |

* **Token** = client-chosen, **unique per session per day**, ASCII, right-padded. A reused token → `J`/`D`.
* The OUCH-lite timestamp is 8 bytes of nanoseconds since midnight. (8 bytes here vs 6 in ITCH: real protocols differ like this, so don't share code blindly.)
* **Order Ref** in `A` is the **same** number the exchange puts in the ITCH `A`. That lets the client spot **its own orders** on the public feed (DD-46).

### 3.5 Snapshot protocol (GLIMPSE-like, over SoupBinTCP on port 30200)

After login the server sends, as sequenced data:

1. ITCH `R` for every symbol,
2. ITCH `A` for **every resting order**, per symbol, per side, best price first, and within a price in **time priority** (so the client rebuilds queues in the right order),
3. Snapshot End `G` (21 bytes): Type `G` (1) + **ITCH sequence number** (20 ASCII) = the sequence number of the first live MoldUDP64 message *not* already contained in the snapshot,
4. then `Z` End of Session.

---

## 4. Repository layout and coding rules

### 4.1 Layout

```
ticktotrade/
├── CMakeLists.txt            # top-level build (Makefile fallback also provided)
├── config/demo.conf          # every port, address, limit, seed in one place
├── common/                   # header-only building blocks
│   ├── endian.h              # big-endian read/write, incl. 48-bit
│   ├── clock.h               # TSC clock + calibration + FakeClock
│   ├── spsc_ring.h           # lock-free single-producer single-consumer queue
│   ├── pool.h                # fixed-size object pool with free list
│   ├── flat_hash_map.h       # open addressing (from Project 3 if you have it)
│   ├── histogram.h           # log-linear latency histogram
│   ├── seqlock.h             # single-writer seqlock for stats
│   ├── token_bucket.h        # rate limiter
│   ├── config.h              # key=value config parser
│   └── log.h                 # async logger front-end (SPSC → logger thread)
├── protocol/
│   ├── itch.h  moldudp64.h  soupbintcp.h  ouch_lite.h  snapshot.h
├── net/                      # thin POSIX wrappers: udp_mcast, udp_unicast, tcp_server, tcp_client, epoll_loop
├── exchange/                 # order_port, matching_engine, itch_publisher, retransmit_store,
│                             # rerequest_server, snapshot_server, session_store, journal, main.cpp
├── sim/                      # agent_sim (agents + fair value model), lossy_relay, recorder, replayer
├── client/                   # sequencer, feed_handler, book_builder, strategy, risk, kill_switch,
│                             # gateway, order_manager, positions, main.cpp
├── tools/                    # itchdump, moldcap (capture), bookcheck, latency_report.py
├── dashboard/dashboard.py    # curses UI reading the stats shared memory
├── tests/                    # unit/, component/, integration/, golden/
├── docs/                     # DESIGN.md RESULTS.md OPTIMISATION_LOG.md
└── demo.sh                   # start | stop | drill <name> | verify | report
```

### 4.2 Coding rules (put these at the top of `DESIGN.md`)

**DD-02: C++20, GCC 11+ or Clang 14+, Linux only (WSL2 on Windows).**
* *Options:* C++17 / C++20 / Rust.
* *Chosen:* C++20, for `std::span`, concepts, designated initializers and `[[likely]]`.
* *Why:* it's the industry language, and C++20 is widely deployed now.
* *Cost:* avoid C++23 features like `std::byteswap`; use `__builtin_bswap*` instead.

**DD-03: No third-party libraries in the trading path.**
* Only the standard library and POSIX. Tests use a 100-line homemade test framework (or GoogleTest if you like, but only in `tests/`).
* *Why:* every line is yours to explain, the build is trivial, and nothing hidden allocates memory.

**Hot-path rules** (the "hot path" is everything between receiving a packet and sending an order):

1. **No heap allocation** after start-up (`new`, `malloc`, a growing `std::vector`, `std::string`, `std::function` that captures). Use pools and fixed arrays. Enforce it with a test (Step 8.5).
2. **No locks.** No mutexes or condition variables. Threads talk only through SPSC queues and seqlocks.
3. **No system calls** on T2 (the trading thread). T1 and T3 make the network calls.
4. **No exceptions** thrown on the hot path. Use error codes or `enum class` results. Exceptions are allowed at start-up.
5. **No virtual calls in tight loops.** Use templates or CRTP; virtual is fine at set-up and control-plane level.
6. **No logging with formatting** on the hot path. Push a fixed binary record to the logger queue and let the logger thread format it.
7. **Integer prices only**, `int64_t` in ITCH units (1/10000 dollar). Never `double` for prices; `double` is OK for signals.
8. **Fixed-width integer types** everywhere (`uint32_t`, not `int` or `long`) when touching the wire.

**DD-04: Decode with `memcpy` at fixed offsets, never `reinterpret_cast` to a packed struct.**
* *Options:* (a) `#pragma pack` structs + `reinterpret_cast`, (b) `memcpy` each field from `buf + offset` then byte-swap.
* *Chosen:* (b).
* *Why:* (a) breaks C++'s strict-aliasing rule and can do misaligned reads (undefined behaviour; it crashes on some CPUs). With (b), compilers turn `memcpy` of 2/4/8 bytes into a single load instruction, so it's just as fast and correct by definition.
* *Interview angle:* "how do you parse a binary protocol safely and fast?"

---

## Stage 0: Foundations

**Goal:** the boring building blocks every later stage uses, each one tested. **Size: S–M.**

### Step 0.1: Build system and test runner

**Build**
* `CMakeLists.txt` with three build types:
  * `Release`: `-O2 -march=native -DNDEBUG`.
  * `Debug`: `-O0 -g`.
  * `Sanitize`: `-O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer`.
  * Add a separate `Tsan` type (`-fsanitize=thread`). TSan can't be combined with ASan.
* Warnings: `-Wall -Wextra -Wpedantic -Wconversion -Wshadow -Werror` in CI (warnings-as-errors only in CI, so local experiments aren't blocked).
* A tiny test framework: `TEST(name) { ... }` with `CHECK(cond)` / `CHECK_EQ(a, b)` that registers itself in a global list and prints PASS/FAIL. Make `ctest` run every test binary.

**DD-05: CMake + ctest, with a Makefile fallback.**
* *Why:* CMake is what firms use, and ctest gives you one command for all tests.
* *Cost:* a little more set-up than a Makefile. Keep a 20-line `Makefile` that calls CMake, so `make test` still works.

**Done when:** `make test` runs an empty test under ASan/UBSan and under TSan.

### Step 0.2: Big-endian helpers (`common/endian.h`)

**Build**
* `load_be16/32/48/64(const uint8_t* p)` and `store_be16/32/48/64(uint8_t* p, value)`.
* **48-bit timestamps:** load 2 bytes + 4 bytes (or 6 single bytes) and combine. **Store:** write the low 48 bits only. Add a debug assert that the value is under 2^48.
* ASCII helpers: `store_alpha(p, len, string_view)` pads with spaces; `load_alpha` trims trailing spaces.

**Pitfalls**
* Shifting a `uint8_t` left by 8 or more without casting first: it's promoted to `int`, so `<< 24` can overflow into the sign bit. Always cast to `uint64_t` before shifting.
* Forgetting that ITCH Stock is **8 bytes, space-padded**, not zero-padded.

**Done when:** round-trip tests pass for 0, 1, max, and random values (10⁶ random values per width).

### Step 0.3: Clocks (`common/clock.h`)

**Build**
* `TscClock`: reads `__rdtsc()` (`<x86intrin.h>`).
  * At start-up, calibrate ticks per nanosecond against `clock_gettime(CLOCK_MONOTONIC_RAW)` over ~200 ms.
  * Then convert with `ns = (tsc - tsc0) * mult >> shift`, using integer multiply-shift instead of floating-point division.
* Check `/proc/cpuinfo` for `constant_tsc` and `nonstop_tsc`. Print a warning if they're missing.
* `WallClock::ns_since_midnight()` using `CLOCK_REALTIME`. This feeds ITCH/OUCH timestamps.
* `FakeClock`: a time you set by hand (for replays and tests). Wrap clock access behind a template parameter or a tiny interface used **only** at component boundaries.

**DD-06: TSC for measuring, `CLOCK_REALTIME` for protocol timestamps.**
* *Why:* `rdtsc` costs ~10–20 ns and never makes a system call, so it's ideal for measuring the hot path.
  It isn't wall-clock time, though. Protocol timestamps must be wall-clock (nanoseconds since midnight), and on one machine every process shares that clock.
* *Cost:* two clocks to keep straight. Name the variables `tsc_*` and `ns_*` so they can never be mixed up.

**DD-07: A `FakeClock` exists from day 1.**
* Anything that reads time takes the clock as a dependency.
* *Why:* without it, Stage 9 (deterministic replay) means rewriting half the code.
* *Interview angle:* "how do you make a time-dependent system testable?"

**Done when:** TSC→ns calibration is within 1% of `CLOCK_MONOTONIC_RAW` across a 1-second sleep, and FakeClock tests pass.

### Step 0.4: Latency histogram (`common/histogram.h`)

**Build**
* Log-linear buckets, like HdrHistogram-lite: for each power of two, 16 sub-buckets.
  That covers 1 ns to 10 s in under 1,000 buckets, with ≤ 6% relative error.
* `record(uint64_t ns)` is a few shifts + one increment, with **no allocation**.
* `merge()`, `percentile(p)`, `max()`, `count()`, `reset()`, and `to_csv()` for `RESULTS.md`.

**DD-08: Fixed log-bucket histogram instead of storing every sample.**
* *Why:* storing 100 million samples costs 400 MB and a sort. A histogram costs 8 KB and O(1) per sample.
* *Cost:* about 6% precision error, which is fine for p99 discussions.
  Keep a "raw samples" mode for small runs to validate the histogram against an exact sort.

**Done when:** on 10⁶ random samples, each percentile is within 6% of the exact sorted answer.

### Step 0.5: Config, pools, flat hash map, token bucket

**Build**
* `config.h`: parses `key = value` lines, `#` comments, typed getters with defaults, and a "print every value used" dump at start-up (great for reproducibility: the dump goes into the log).
* `pool.h`: `Pool<T, N>` with a contiguous array and an intrusive free list. `alloc()` returns an index (`uint32_t`) or `kNone`; `free(idx)`. **Indices, not pointers**: they're half the size, they can live in queues, and they're easy to validate.
* `flat_hash_map.h`: open addressing with linear probing and backward-shift deletion; key `uint64_t`, value `uint32_t` (an index into a pool). Fixed capacity chosen at start-up (fail loudly if it's full, never rehash on the hot path).
* `token_bucket.h`: `tokens = min(cap, tokens + elapsed_ns * rate / 1e9)`, done in integers; `try_take(n)`.

**DD-09: Fixed capacity everywhere, decided at start-up.**
* *Why:* growth means allocation and rehash spikes, which show up as p99.9 latency.
* *Cost:* you must size things (max orders, max symbols). If a limit is hit, **reject and alarm**; never silently grow.

**Done when:** each structure has unit tests, including "full" and "empty" edge cases.

### Step 0.6: Async logger front-end (`common/log.h`)

**Build:** each thread gets its own SPSC queue of fixed 64-byte log records:
`{tsc, level, event_id, 6 × uint64 args}`.
* The logger thread (Stage 6) drains all queues, formats the text and writes the file.
* If a queue is full, increment `dropped_logs` (never block the hot path).

**DD-10: Binary log records, formatted later by another thread.**
* *Why:* formatting text (`snprintf`) takes 200 ns–1 µs, and writing a file is a system call. Neither belongs on the hot path.
* *Cost:* log messages are "event id + numbers", not free text. Keep an `event_id → format string` table.

> **Stage 0 recap:** endian helpers, two clocks (TSC for measuring, realtime for protocols, plus a FakeClock), a histogram, a config file, pools, a flat hash map, a token bucket, and a non-blocking logger front-end. Everything has a fixed size and everything is tested.

---

## Stage 1: Wire protocol library

**Goal:** encoders and decoders for ITCH, MoldUDP64, SoupBinTCP, OUCH-lite and Snapshot that are **exact, fast and impossible to crash**. **Size: M.**

### Step 1.1: ITCH 5.0 codec (`protocol/itch.h`)

**Build**
* One `struct` per message with plain host-order fields, e.g. `struct AddOrder { uint16_t locate; uint64_t ts; uint64_t ref; char side; uint32_t shares; Stock stock; uint32_t price; };`
* `constexpr size_t kLen<AddOrder> = 36;` and `static_assert` every length against the table in §3.1.
* `encode(const AddOrder&, uint8_t* out) -> size_t` writes exactly 36 bytes, using `store_be*` at fixed offsets.
* **Decoder = a visitor:** `template<class H> size_t decode(const uint8_t* p, size_t len, H& handler)`.
  * It switches on `p[0]`.
  * It checks `len >= kLen<T>`, decodes the fields and calls `handler.on(const AddOrder&)`.
  * It returns the bytes consumed, or 0 if the message is too short or unknown.
* **Unknown message types:** skip them (the transport gives you the length), and count them in a stat.

**DD-11: A visitor/handler template rather than returning a `std::variant`.**
* *Options:* (a) decode into `std::variant<...>`, (b) virtual `on_*` callbacks, (c) templated handler.
* *Chosen:* (c).
* *Why:* the compiler inlines the handler into the switch, so there's no copy into a variant and no virtual call. This is how production feed handlers are usually written.
* *Cost:* more template code, and error messages get uglier.

**DD-12: Decode ITCH into normalized structs once, at the edge.**
* The rest of the system never sees raw bytes.
* *Why:* only one place knows the wire format. If you added a second exchange, only this layer would change.

**Pitfalls**
* The ITCH timestamp is 6 bytes, but the OUCH timestamp is 8 bytes.
* `Shares` and `Price` are 4-byte unsigned. Check for `price == 0` and for price not being a multiple of the tick (100) on the exchange side; the decoder just decodes.

**Done when**
* "Golden bytes" tests: hand-write the hex for one message of each type from the spec table, and check `encode` produces exactly those bytes and `decode` gives the struct back.
* 10⁶ random round trips pass.

### Step 1.2: MoldUDP64 codec (`protocol/moldudp64.h`)

**Build**
* `PacketBuilder`: holds a fixed buffer (max payload, DD-13), session, next sequence number.
  * `try_append(const uint8_t* msg, uint16_t len) -> bool`: false if it wouldn't fit.
  * `finish() -> span`: writes the header (count) and returns the bytes.
  * `heartbeat(next_seq)` and `end_of_session(next_seq)` builders.
* `PacketView`: parses the header and iterates message blocks (`for (auto msg : view)`). It **validates every length against the remaining bytes**, and stops plus counts an error if a length is impossible.
* `RequestPacket` encode/decode (20 bytes).

**DD-13: Max MoldUDP64 payload = 1,400 bytes.**
* *Why:* Ethernet MTU is 1,500. Subtract IP (20) and UDP (8) headers → 1,472 maximum before **IP fragmentation**. If one fragment of a fragmented datagram is lost, the whole datagram is lost, so fragmentation multiplies loss. We stay well under, at 1,400, for safety.
* *Cost:* more packets per second at high rates. Fine.
* *Interview angle:* "why not send bigger UDP packets?"

**Done when:** round trips of packets with 0, 1 and max messages pass; a truncated packet is rejected without reading out of bounds (run under ASan).

### Step 1.3: SoupBinTCP codec (`protocol/soupbintcp.h`)

**Build**
* `encode_*` for every packet type in §3.3.
* **`FrameReader`**, the most important piece. TCP is a **byte stream, not a message stream**: one `recv` may hold half a packet or three and a half packets.
  * Keep a fixed input buffer (e.g. 64 KB).
  * Append whatever `recv` returns.
  * Then loop: if ≥ 2 bytes, read the length L; if ≥ 2 + L bytes, hand the packet to the handler and advance.
  * Compact the buffer (move the leftover bytes to the front) when the read position passes half the buffer.
  * If L > max packet size, it's a **protocol error → disconnect**.
* The ASCII sequence number in Login: right-justified, space-padded, 20 chars. Write `parse_ascii_u64` and `format_ascii_u64` helpers with tests.

**Pitfalls**
* Assuming one `recv` = one packet. It works on loopback 99.9% of the time and then breaks in the demo. Your test must feed bytes **one at a time** and in random chunk sizes.

**Done when:** a fuzz-style test feeds 10⁵ random packets through `FrameReader` with random chunk splits and gets identical packets out.

### Step 1.4: OUCH-lite codec (`protocol/ouch_lite.h`)

**Build:** same pattern as ITCH, using the tables in §3.4. Tokens are `struct Token { char c[14]; }` with comparisons, a hash and a `to_string`.

**DD-14: Fixed-length messages, simplified from real OUCH.**
* *Why:* real OUCH 5.0 has variable-length "appendages" (optional fields). Fixed lengths keep our parser simple and are what OUCH 4.x used.
* *Cost:* less flexible, which is fine for a demo. Write the honest sentence in `DESIGN.md`: "simplified from OUCH 4.2, not byte-compatible with production OUCH."

### Step 1.5: Snapshot messages and a fuzz harness

**Build**
* Snapshot End `G` encode/decode.
* `tests/fuzz_decoders.cpp`: for 10⁷ iterations, generate random bytes (random lengths 0–2000) and run every decoder.
  It must never crash, and ASan must report nothing.
  * Option: use libFuzzer (`clang -fsanitize=fuzzer`) in a separate target.

**Done when:** the fuzz run is clean under ASan + UBSan.

**Interview angle (whole stage):** "How do you parse a binary feed safely and fast?" → fixed offsets, `memcpy` loads, byte swaps, length checks before every read, an inlined visitor, and fuzzing.

> **Stage 1 recap:** five codecs, every message length `static_assert`ed, golden-byte tests from the spec, TCP framing that survives any chunking, and fuzzing to prove decoders can't be crashed.

---

## Stage 2: Exchange core

**Goal:** a multi-symbol matching engine whose output is the ITCH stream. **Size: M.**

### Step 2.1: Symbols and the stock directory

**Build**
* The config lists 8 fake symbols with starting prices and round lots, e.g.:
  `ALPHA 150.00`, `BRAVO 42.10`, `CHRLY 310.55`, `DELTA 77.00`, `ECHOO 12.34`, `FXTRT 220.00`, `GOLFF 95.50`, `HOTEL 501.25`.
* Stock Locate = 1..N in config order. A `Stock` (8 chars, space-padded) ↔ locate lookup.

**DD-15: Fake ticker names, never real ones.**
* *Why:* nobody mistakes it for real data, and there are no questions about data licensing.

### Step 2.2: Matching engine (one book per symbol)

**Build**
* Per symbol: bids and asks. Each price level has a FIFO queue of orders.
  * Good choices:
    * a price-indexed ladder (array) of levels, each with an **intrusive doubly-linked list** of orders that live in a global `Pool<Order>`; or
    * `std::map` + `std::list` to start (correct first, fast later).
* An `Order` holds:
  * `ref` (global, increasing from 1, used in ITCH);
  * `session_id` + `token` (who owns it, for OUCH);
  * `side`, `price`, `remaining`, `tif`.
* Operations: `enter`, `cancel(shares_to_keep)`, `replace`.
* Matching follows price-time priority. **A trade's price = the resting order's price.**
* **Exchange-side checks** (to reject nonsense, separate from the client's own risk): price > 0 and a multiple of the tick, `0 < shares ≤ 1,000,000`, known symbol, unique token per session, and a price collar of ±10% from the last trade (rejection reason `R`).
* `MatchNumber`: global, increasing from 1, one per fill.

**DD-16: The engine is a pure function of its inputs plus the clock.**
* It doesn't touch sockets. It gets `(session, OuchMessage, now_ns)` and emits events through a sink interface:
  `on_accepted`, `on_executed(maker, taker, px, qty, match)`, `on_canceled`, `on_rejected`, `on_replaced`, `on_book_add`, `on_book_exec`, `on_book_cancel`, `on_book_delete`, `on_book_replace`.
* *Why:*
  * unit tests need no network;
  * journal replay (Stage 9) reproduces the **byte-identical** feed;
  * the same engine can be used inside the client's backtester as the simulated exchange.

**Pitfalls**
* **Self-trade:** decide the policy now and document it. Recommended: "cancel the newest" — the incoming order's remainder is cancelled with reason `S`.
* **IOC remainder:** emit OUCH Canceled (`I`) and **no** ITCH message, because it never rested.
* **Replace semantics:** the new order goes to the **back** of the queue even if only the size changed.
  (Real exchanges often keep priority when size *decreases*; mention this as a known simplification.)

### Step 2.3: Engine events → ITCH messages

**Build** the mapping (and test each row):

| Engine event | ITCH emitted |
|---|---|
| Order rests (fully or remainder) | `A` (ref, side, **resting** shares, stock, price) |
| Resting order trades | `E` (resting ref, shares, match number) |
| Partial cancel of resting order | `X` (ref, cancelled shares) |
| Full cancel | `D` (ref) |
| Replace of resting order | `U` (old ref, new ref, shares, price) |
| Aggressor's executed part | nothing (the `E` on the resting order already reports the trade) |

* Each ITCH message gets the **next sequence number** the moment it's created. **The sequence number is the global order of truth.**
* Session start: `S`/`O`, then `R` × N, then `S`/`S`, then `S`/`Q` (market open).
  End: `S`/`M`, `S`/`E`, `S`/`C`, then MoldUDP64 end-of-session packets for a few seconds.

**DD-17: Every engine event is published in the same order it happened, from one thread.**
* *Why:* clients rebuild books by applying messages in sequence order. Any reordering at the source would corrupt every book downstream.
* *Interview angle:* "why are matching engines single-threaded per instrument?"

**Done when:**
* a property test sends 10⁶ random orders, captures the ITCH stream, rebuilds books from it, and checks they equal the engine's own books **after every order**;
* quantity conservation holds: entered = executed×2 + cancelled + resting.

> **Stage 2 recap:** per-symbol price-time engine, exchange-side sanity checks, global order refs and match numbers, and a deterministic event → ITCH mapping where the sequence number is the truth.

---

## Stage 3: Market data distribution

**Goal:** publish the feed over multicast exactly as an exchange would, recover lost data, serve snapshots, and break the network on purpose. **Size: L.**

### Step 3.0: The exchange event loop

**Build:** one thread with `epoll` (level-triggered) watching:
* the order-port listen socket and session sockets,
* the snapshot listen socket and its sessions,
* the re-request UDP socket,
* the control UDP socket,
* a `timerfd` (1 ms tick) for heartbeats and timeouts.

**All sockets are non-blocking.** Each TCP session has an **output buffer**. If `send` returns `EAGAIN`, keep the rest and watch for `EPOLLOUT`. If a session's output buffer goes over a limit (e.g. 4 MB), **disconnect it** (a slow consumer must not slow the exchange).

**DD-18: A single-threaded exchange.**
* *Options:* one thread for everything / an I/O thread + an engine thread / one thread per symbol.
* *Chosen:* one thread.
* *Why:* deterministic, no locks, the event order is obvious. At demo rates (≤ 1 M msg/s) one core is enough.
* *Cost:* it can't use multiple cores. Production answer: **shard by symbol**, one engine thread per group of symbols, each with its own feed stream. NSE does something similar: instruments are spread across multicast streams, each with its own sequence numbers.

### Step 3.1: MoldUDP64 publisher

**Build**
* A UDP socket with:
  * `IP_MULTICAST_IF` = 127.0.0.1 (or the configured interface),
  * `IP_MULTICAST_TTL` = 0 or 1,
  * `IP_MULTICAST_LOOP` = 1 (so processes on the same machine receive it),
  * a large `SO_SNDBUF`.
* ITCH messages are appended to the current `PacketBuilder`.
* **Flush policy:**
  1. the packet is full (the next message doesn't fit), or
  2. the end of the current event-loop iteration (all inbound data in this wake-up has been processed).
* After `sendto`, the packet's messages are also stored in the `RetransmitStore` (step 3.3).

**DD-19: "Flush at end of burst", not "flush on a timer".**
* *Options:* (a) send each message in its own packet, (b) wait up to X µs to fill packets, (c) flush when full or when there's no more work right now.
* *Chosen:* (c).
* *Why:* (a) means one system call per message and too many packets per second. (b) adds up to X µs of **artificial latency** to every message. (c) batches naturally under load and adds zero waiting when quiet.
* *Interview angle:* "latency vs throughput trade-off in a publisher."

### Step 3.2: Heartbeats and end of session

**Build**
* If no packet was sent for 1 s, send a heartbeat (count 0, sequence = next expected).
* At end of session, send end-of-session packets (`0xFFFF`) once per second for 5 s, then exit.

**Why the heartbeat carries the next sequence number:** if the *last* data packet before a quiet minute was lost, nothing else would tell the client. The heartbeat's sequence number reveals the gap within a second.

### Step 3.3: Retransmit store and re-request server

**Build**
* `RetransmitStore`: the last **N messages** (e.g. 2,000,000) in two fixed rings:
  * a **byte arena** holding message bytes back to back,
  * an **index ring**: `seq → (offset, length)`.
  * Old messages are overwritten. You can serve exactly `[oldest_seq, next_seq − 1]`.
* `ReRequestServer`, on each UDP request:
  1. check the session matches (else ignore);
  2. clamp the count to `max_per_request` (e.g. 1,000);
  3. if the start is older than `oldest_seq`, **send nothing** and count `rerequest_out_of_window`;
  4. otherwise build normal MoldUDP64 packets from the stored bytes and `sendto` the requester's address.
* **Per-requester rate limit** (token bucket: e.g. 20 requests/s, burst 50). Drop requests beyond it and count them.

**DD-20: Answer out-of-window requests with silence, like the spec, rather than a custom error.**
* *Why:* the client must handle "no answer" anyway (UDP can lose the request or the reply), so one recovery path, **timeout → retry → snapshot**, covers every failure.
* *Cost:* recovery from a too-old gap is slower (it waits for the timeout).
* *Interview angle:* "design for the failure you can't avoid, and the others become special cases of it."

**DD-21: Rate-limit re-requests.**
* *Why:* when a network blip hits 100 clients at once, they all re-request at once (a "retransmission storm") and can take down the re-request server, or the exchange if they share a thread.
  Real exchanges limit this. We do too.

### Step 3.4: Snapshot server

**Build**
* A SoupBinTCP server on port 30200.
* After login, generate the snapshot **synchronously inside the event loop**:
  * `R` messages,
  * then `A` for every resting order in priority order,
  * then `G` with `next_seq` at this exact moment,
  * then `Z`.
* Push it into the session's output buffer, so it's sent without blocking the loop.

**DD-22: Snapshot built inside the exchange thread (consistent by construction).**
* *Options:*
  * (a) the exchange generates it between two events, so it's automatically consistent with sequence `next_seq − 1`;
  * (b) a separate snapshot process subscribes to the feed, keeps its own books and serves snapshots (decoupled, the way many real services work);
  * (c) periodic snapshots on a separate multicast channel.
* *Chosen:* (a), for simplicity and correctness.
* *Cost:* a big snapshot pauses matching for a moment. Measure it and record it in `RESULTS.md` (e.g. "10k orders → 0.8 ms pause").
* *Stretch:* implement (b) by re-using your client's feed handler. That's a great "dog-fooding" story.

### Step 3.5: The lossy relay (fault injector)

**Build:** a separate process that joins multicast A, applies faults, and re-sends to multicast B. The faults are configurable live via its control port:
* `drop p` (independent random drops), `burst p len` (drop runs of `len` packets),
* `reorder p maxdelay_packets`, `dup p`, `delay_us d jitter_us j`,
* `blackout ms` (drop everything for a while → tests heartbeat gap detection and the stale-data kill switch).

Use a **seeded** RNG. Log every dropped `(seq, count)`, so tests can check the client recovered exactly those.

**DD-23: A separate relay process, not faults inside the publisher.**
* *Why:*
  * the exchange stays clean;
  * different clients can subscribe to different relays (feeds A or B) to get different loss patterns, which is realistic, because loss usually happens at the receiver (a full socket buffer, a busy NIC);
  * agents read the clean feed.
* *Cost:* one extra hop of latency (~10–30 µs on loopback). Measure it and exclude it from client tick-to-trade.

**Pitfalls (multicast on one machine)**
* `lo` may need multicast enabled: `sudo ip link set lo multicast on` and `sudo ip route add 239.192.0.0/14 dev lo`.
* Many receivers on one host need `SO_REUSEADDR` (and `SO_REUSEPORT`) on the receive sockets, binding to the group port.
* **Receive buffer overflow is the #1 real cause of "gaps".** Raise `SO_RCVBUF` (and `sysctl net.core.rmem_max`). Check `netstat -su` for "receive buffer errors": those are drops inside your *own* machine.

**Done when:**
* a test receiver with 0% injected loss sees every sequence number exactly once, for 10 minutes;
* with loss, the relay's drop log lists exactly the gaps the receiver saw.

> **Stage 3 recap:** single-threaded epoll exchange, MoldUDP64 publisher with burst flushing and heartbeats, retransmit ring + rate-limited re-request server, in-loop consistent snapshots, and a seeded fault-injecting relay. Know why each choice was made.

---

## Stage 4: The fake market (agent simulator)

**Goal:** realistic-looking order flow at a controllable rate. **Size: M.**

### Step 4.1: Fair-value model

**Build:** for each symbol i, a hidden fair value in ticks follows a **correlated random walk**:
`dV_i = β_i · dM + σ_i · dW_i`
* `M` is a shared "market" factor, so symbols move partly together.
* Update every 1 ms of simulated time.
* Add occasional **jumps** (a news shock: probability p per second, size ±k ticks) so strategies see sudden moves.

**DD-24: Agents trade around a hidden fair value, not around the current book mid.**
* *Why:* if everyone quotes around the mid, the mid never moves meaningfully. A hidden fair value gives prices a direction, and gives informed traders something to know.

### Step 4.2: Agent types

| Agent | Count | Behaviour | Why it exists |
|---|---|---|---|
| Market maker | 4 | Quotes bid/ask around **its estimate** of fair value; sizes 100–500; re-quotes on fills or when fair moves ≥ 1 tick; inventory skew | supplies liquidity, a realistic spread |
| Noise trader | 30 | Random IOC or limit orders near the mid, Poisson arrivals | random flow, the market makers' customers |
| Momentum trader | 8 | Buys after up-moves, sells after down-moves | trends and bursts |
| Informed trader | 4 | Sees the true fair value with small noise; takes liquidity when the market is mispriced by > k ticks | adverse selection for market makers |
| "Whale" | 1 | Occasionally sends a large order that sweeps several levels | stress-tests the books and the feed bursts |

* **Arrivals:** each agent's next action time = now + Exponential(λ). That's a **Poisson process**, the standard model for random order arrivals.
* **Each agent has its own SoupBinTCP session** (50 TCP connections), its own token counter and its own seeded RNG (`seed = base_seed * 1000 + agent_id`).
* **Agents read the clean multicast feed** using the client's feed handler library (once Stage 5 exists; until then, a simple "last price from fills" fallback).

**DD-25: Agents are real network clients of the exchange (no shortcuts or side channels).**
* *Why:*
  * the exchange is tested by ~50 concurrent sessions;
  * it proves the client library works;
  * the demo looks like a real market.
* *Cost:* not deterministic across runs in live mode (network timing varies). Be honest about it: **determinism is guaranteed in replay mode only** (Stage 9).

### Step 4.3: Rate control

**Build:** a global `intensity` multiplier (from config and the control port) scales every λ. Measure and record the maximum sustainable rates:
* exchange inbound orders/s,
* feed messages/s,
* the point where the relay or clients start dropping.

### Step 4.4: Recorder and replayer

**Build**
* `moldcap`: joins a multicast group and writes each packet with a capture timestamp to a file:
  `[uint64 capture_ns][uint16 len][bytes]`.
* `replayer`: reads a capture file and re-publishes it at `1×` (respecting the recorded gaps), `N×`, or `max` speed, onto any group.

**Why:** you can now record one "trading day" and replay it identically into your client as many times as you like. That's the base of all repeatable testing and benchmarking.

**Done when:**
* spreads stay sensible (1–5 ticks typical);
* no symbol "dies" (both sides of the book exist 99% of the time);
* the message rate matches the intensity setting within ±10%.

> **Stage 4 recap:** a correlated random-walk fair value with jumps; five agent types on real TCP sessions with Poisson arrivals and seeded RNGs; an intensity knob; packet capture and replay.

---

## Stage 5: Feed handler and book builder

**Goal:** the most important stage. A client that is **always correct** about the book, no matter what the network does, and **knows when it isn't**. **Size: L.**

### Step 5.1: Receiving

**Build**
* Multicast socket: bind to the group port, `IP_ADD_MEMBERSHIP` on the interface, large `SO_RCVBUF`.
* `SO_TIMESTAMPNS`, to get a **kernel receive timestamp** for every packet via `recvmsg` control messages (used in Stage 8 as T0).
* A unicast socket for re-request responses (its own port).
* A busy-poll loop (`recvmmsg` with `MSG_DONTWAIT`, up to 32 packets per call) or `epoll`. Make it configurable; this is an optimisation experiment in Stage 8.

### Step 5.2: The sequencer state machine (the heart of the client)

**States:** `INIT` → `SNAPSHOT_LOADING` → `LIVE` ⇄ `RECOVERING` → (gap too old) → `SNAPSHOT_LOADING`. Plus `STALE` (a flag, not a state: "no packet or heartbeat for > X ms").

**Variables:** `session`, `expected_seq` (next message I need), `pending` (a fixed-size map `seq → packet copy` for out-of-order packets), `gap_start`, `gap_requested_at`, `retries`.

**Rules for each arriving packet (start seq `s`, count `c`):**
1. **Different session id** → the exchange restarted. Drop all books, state = `SNAPSHOT_LOADING` (or start at seq 1 if it's the very start of a session).
2. `c == 0xFFFF` → end of session: mark it, stop trading, keep serving final checks.
3. `c == 0` (heartbeat) → if `s > expected_seq` → there's a gap `[expected_seq, s − 1]` → go to rule 6.
4. `s + c ≤ expected_seq` → **duplicate**. Drop it and count it.
5. `s ≤ expected_seq < s + c` → **in order** (maybe partly duplicate). Apply messages from `expected_seq` onward. Then **drain** `pending`: while it holds `expected_seq`, apply it.
6. `s > expected_seq` → **gap**:
   * store the packet in `pending` (if full: give up and snapshot);
   * if not already recovering: state = `RECOVERING`, send a re-request for `(expected_seq, min(s − expected_seq, max_req))`, and start a timer.
7. **Timer fires** with the gap still open → retry with backoff (e.g. 5 ms, 10 ms, 20 ms …). After K retries, or if the gap is older than the exchange's window → **snapshot recovery**.

**DD-26: Never apply a message out of sequence order, ever.**
* *Why:* applying `E` before the `A` it refers to corrupts the book silently. Buffering and waiting is always correct. A wrong book is far worse than a late book.

**DD-27: While `RECOVERING`, the book is marked stale and the strategy must not trade on it.**
* *Why:* a gap means the book may be wrong. The strategy gets a `book_state` flag with every update; risk blocks new orders when it's stale, and the strategy **pulls its quotes**.
* *Interview angle:* "your feed has a gap and you have quotes in the market: what do you do?" → cancel first, then recover.

**DD-28: A bounded pending buffer, then snapshot.**
* *Why:* an unbounded buffer is an unbounded memory spike. Past a limit (e.g. 50,000 messages), a snapshot is faster anyway.

**Pitfalls**
* Off-by-one between "sequence of the first message in the packet" and "next expected".
* Forgetting that **one packet holds many messages**: a gap check must compare `s` to `expected_seq`, not count packets.
* Sending a new re-request for **every** out-of-order packet during one gap (a self-made storm). Send **one** request per gap per retry interval.

### Step 5.3: Late join and snapshot recovery

**Build** (the classic sequence; get the order exactly right):
1. **First** join multicast and start buffering packets into `pending` (don't apply them).
2. **Then** connect to the snapshot server and load the snapshot into fresh books.
3. Read the snapshot's `G` → `snap_next_seq`.
4. Discard pending messages with `seq < snap_next_seq` (already included in the snapshot).
5. Set `expected_seq = snap_next_seq` and drain pending. If there's a gap between the snapshot and the first buffered packet, re-request it (rule 6).
6. State = `LIVE`.

**DD-29: Join the live feed before requesting the snapshot.**
* *Why:* if you take the snapshot first and then join, the messages published in between are lost forever (or need a big re-request).
  Buffering first guarantees an overlap.
* *Interview angle:* the most common late-join design question.

### Step 5.4: Book builder (order-level, multi-symbol)

**Build**
* An **order-level book** (also called market-by-order, MBO): it tracks every individual order, not just price levels.
  * A global `FlatHashMap<order_ref → pool index>`; `Pool<BookOrder>{locate, side, price, shares}`.
  * Per symbol: a price ladder per side (array indexed by price ticks around a base, growable only at start-up or in a recovery state). Each level has `{total_shares, order_count}`.
* Apply ITCH:
  * `A` add,
  * `E`/`X` reduce (remove at 0),
  * `D` delete,
  * `U` = delete the old ref + add the new ref (same side, same locate).
* Best bid/ask are tracked by index (move outwards when a best level empties).
* After applying a message, emit a compact `BookUpdate{locate, best_bid, bid_qty, best_ask, ask_qty, seq, t0_tsc, flags}` for the strategy.

**DD-30: Track every order, not just price levels (order-level, not level-only).**
* *Why:* ITCH refers to **orders** by ref (`E`/`X`/`D` give no price), so you must keep orders anyway. It also lets you find your own orders' queue positions (DD-46).
* *Cost:* more memory (~32 bytes per resting order); fine.

**Checks**
* A crossed book (`bid ≥ ask`) after a message → count it and alarm (on real feeds a lock or cross can briefly happen; in our exchange it must never happen).
* An unknown order ref in `E`/`X`/`D` → a **hard error** in `LIVE` (it means a missed message) → treat as a gap → snapshot.

### Step 5.5: End-of-session verification

**Build**
* **Book hash:** for each symbol, FNV-1a over `(side, price, shares, order_count)` of every level, best to worst.
* The exchange writes its hashes at the end of day (via the control port or a file). The client computes its own.
* `tools/bookcheck` compares them and prints MATCH or MISMATCH per symbol.

**Done when (the MVP acceptance test):**
1. 0% loss, 10 minutes: no gaps, all book hashes MATCH.
2. 1% random loss: every gap recovered by re-request; hashes MATCH.
3. Bursts of 200 packets dropped: recovered (re-request or snapshot); hashes MATCH.
4. Reorder + duplicates on: hashes MATCH; the duplicate counter is above 0.
5. Client started 30 s late: hashes MATCH.
6. Exchange restarted mid-run: the client detects the new session and resyncs.
7. Blackout 3 s: `STALE` is raised within the configured time and cleared after recovery.

> **Stage 5 recap:** one sequencer state machine with six rules; never apply out of order; mark the book stale during gaps; bounded buffering; join-then-snapshot for late joiners; an order-level book; end-of-day hash verification. **This is the MVP. Stop here if you must, and you'll still have a very strong project.**

---

## Stage 6: Threads and lock-free queues

**Goal:** split the client into pinned threads that talk only through lock-free queues, without changing a single answer. **Size: M.**

### Step 6.1: The SPSC ring buffer (`common/spsc_ring.h`)

**Build:** `template<class T, size_t N> class SpscRing` (N a power of two, T trivially copyable).

```cpp
// producer side                             // consumer side
alignas(64) std::atomic<uint64_t> head_{0};  alignas(64) std::atomic<uint64_t> tail_{0};
alignas(64) uint64_t cached_tail_ = 0;       alignas(64) uint64_t cached_head_ = 0;
alignas(64) T slots_[N];

bool try_push(const T& v) {
    uint64_t h = head_.load(std::memory_order_relaxed);        // only I write head
    if (h - cached_tail_ == N) {                               // looks full?
        cached_tail_ = tail_.load(std::memory_order_acquire);  // refresh my copy of tail
        if (h - cached_tail_ == N) return false;               // really full
    }
    slots_[h & (N - 1)] = v;                                   // write the data FIRST
    head_.store(h + 1, std::memory_order_release);             // THEN publish it
    return true;
}
bool try_pop(T& out) {
    uint64_t t = tail_.load(std::memory_order_relaxed);
    if (t == cached_head_) {
        cached_head_ = head_.load(std::memory_order_acquire);  // pairs with the release above
        if (t == cached_head_) return false;                   // empty
    }
    out = slots_[t & (N - 1)];
    tail_.store(t + 1, std::memory_order_release);             // slot may now be reused
    return true;
}
```

**The four design decisions inside these 25 lines (explain each in interviews):**

* **DD-31: Release/acquire, not `seq_cst`.**
  The producer's `release` store of `head` guarantees the slot write is visible before the new head is.
  The consumer's `acquire` load of `head` guarantees it sees that slot data. Nothing stronger is needed. `seq_cst` adds a full fence (slow on x86 for stores).
* **DD-32: Head and tail on separate 64-byte cache lines.**
  Otherwise the producer writing `head` and the consumer writing `tail` keep stealing the same cache line from each other's core ("false sharing"). That costs ~50–100 ns per operation.
* **DD-33: Cached copies of the other side's index.**
  The producer only re-reads `tail` (a cross-core cache miss) when the ring *looks* full. Most pushes touch no shared line at all except `head` itself.
* **DD-34: 64-bit counters that never wrap, masked with `& (N − 1)`.**
  No "is it full or empty?" ambiguity, no modulo division. At 1 billion items per second a 64-bit counter overflows after ~584 years.

**Done when**
* A stress test pushes 10⁹ increasing integers from one thread and pops them on another, checking each equals previous + 1. Run it under TSan with a smaller count (TSan is slow).
* Variants with N = 2 and N = 4 (tiny rings stress the full/empty edges).

### Step 6.2: Benchmark it honestly

**Build:** a benchmark where the producer writes `tsc_now` into each item and the consumer records `tsc_now − item.tsc` in a histogram. Compare:
* (a) `SpscRing`,
* (b) `std::mutex` + `std::condition_variable` + `std::deque`,
* (c) `std::mutex` + busy-poll.

Measure throughput (items/s) and handoff latency p50/p99/p99.9, with threads pinned to two different physical cores. Write the table into `RESULTS.md`.

**What you should expect to see:**
* SPSC p50 in the tens of nanoseconds.
* The mutex + condvar version is microseconds, because waking a sleeping thread is a kernel operation.

The **tail** difference is the real story; plot it.

### Step 6.3: Thread layout and ownership (the "single-writer principle")

| State | Owner thread (the only writer) | Readers get it via |
|---|---|---|
| Sequencer state, pending buffer, sockets for market data | T1 net | `md_q` (BookUpdate events) |
| Books, signals, strategy state, **positions**, risk state, kill switch | T2 trading | `order_q` (order requests) |
| SoupBinTCP session, order wire state, sequence counter | T3 gateway | `exec_q` (execution reports back to T2) |
| Log files | T4 logger | per-thread log rings |
| Stats snapshot | T5 stats/control | seqlock shared memory |

**DD-35: Every piece of state has exactly one writer thread.**
* *Why:* with one writer there are no locks and no races, and "who changed this?" always has one answer.
  Any cross-thread need becomes a **message**.
* *Interview angle:* "how do you avoid locks in a multi-threaded trading system?"

**DD-36: Book building and strategy on the same thread (T2), not split.**
* *Options:* (a) T1 builds books and sends top-of-book to the strategy thread, (b) T1 only decodes, and T2 builds books and runs the strategy.
* *Chosen:* (b).
* *Why:* the strategy reads the book directly in its own cache with no copying, and the book is never read while being written.
  T1 stays lean, so it never falls behind the network (falling behind = UDP drops).
* *Cost:* T2 does more work. If T2 becomes the bottleneck, this is the first thing to revisit (document it).

**DD-37: Positions are owned by T2 and updated only from OUCH executions (via `exec_q`), never from the ITCH feed.**
* *Why:* the private channel is the legal record of your trades. The public feed doesn't say whose trade it was (except through your own order refs), and it can arrive earlier or later than your private fill.

### Step 6.4: What happens when a queue is full (decide per queue!)

| Queue | If full… | Why |
|---|---|---|
| `md_q` (T1 → T2) | T1 marks the feed **stale**, keeps its sequence state, and T2 later resyncs (snapshot) | dropping market data silently would corrupt books; blocking T1 would cause UDP drops |
| `order_q` (T2 → T3) | T2 **rejects the order internally** (risk event `queue_full`) | never block the trading thread; an unsent order is safe |
| `exec_q` (T3 → T2) | must never happen: size it at 10× the max open orders; if it does, **trip the kill switch** | losing a fill = a wrong position = real money risk |
| log rings | drop the record, increment `dropped_logs` | logs are less important than trading |

**DD-38: Every queue has a written "full" policy.** Interviewers love "what happens when your queue fills up?"

### Step 6.5: Pinning, spinning and start/stop

**Build**
* `pthread_setaffinity_np`: T1, T2 and T3 each on its own **physical** core (use `lscpu -e` to avoid two hyper-thread siblings of one core).
* Idle strategy per thread, configurable: `spin` (busy loop with `_mm_pause()`), `spin_then_yield`, or `block` (epoll wait).
  T1, T2 and T3 default to spin; T4 and T5 sleep.
* **Start order:**
  1. logger, then stats;
  2. gateway connects and logs in;
  3. feed handler joins and snapshots;
  4. T2 starts **quoting only when** the feed is `LIVE` **and** the gateway is `LOGGED_IN`.
* **Stop order (SIGINT):**
  1. the signal handler only sets an atomic flag;
  2. T2 trips the kill switch → cancel all → waits for cancel acks (max 2 s);
  3. T3 sends logout;
  4. threads join in reverse order;
  5. the final stats are written.

**DD-39: Busy-spinning on hot threads.**
* *Why:* a sleeping thread takes 5–50 µs to wake up (scheduler latency). Spinning reacts in nanoseconds.
* *Cost:* 100% of a core each, plus heat and power. In production you'd also isolate those cores from the OS scheduler (`isolcpus`, `nohz_full`). Mention that you can't fully do this in WSL2.

### Step 6.6: Stats through a seqlock (`common/seqlock.h`)

**Build**
* Each thread keeps its counters as `std::atomic<uint64_t>` that **only it writes**: `store(load(relaxed) + 1, relaxed)`, which is cheap since there's no locked read-modify-write instruction.
* Every 250 ms, T5 reads all counters and histograms and writes one `StatsSnapshot` into **POSIX shared memory** (`shm_open` + `mmap`) using a seqlock:
  1. increment `seq` (now odd),
  2. write the data,
  3. increment `seq` (now even).
* The Python dashboard reads `seq`, copies the data, and reads `seq` again. It retries if the two differ or are odd.

**DD-40: A seqlock for one-writer/many-reader snapshots.**
* *Why:* readers can never slow the writer down (they never write to anything shared), which a mutex can't guarantee.
* *Cost:* readers may retry. That's fine for a dashboard.

> **Stage 6 recap:** a 25-line SPSC ring with four deliberate decisions (release/acquire, separate cache lines, cached indices, non-wrapping counters); a benchmark against mutexes; single-writer ownership; a written "queue full" policy for each queue; pinning and spinning; clean start/stop; seqlock stats.

---

## Stage 7: Strategy, risk and order gateway

**Goal:** close the loop, from book update to order on the wire, safely. **Size: L.**

### Step 7.1: Gateway session (T3)

**Build:** a SoupBinTCP client state machine:
`DISCONNECTED → CONNECTING → LOGIN_SENT → LOGGED_IN → (link dead or closed) → RECONNECT_WAIT (backoff 100 ms → 200 ms → … max 5 s) → CONNECTING`

* `TCP_NODELAY` on (disable Nagle's algorithm), non-blocking socket, an output buffer for partial writes, `SO_SNDBUF` sized sensibly.
* Track `next_expected_seq`: the count of sequenced messages processed, **persisted** to a small file on every update (or every N updates plus at shutdown).
* **Reconnect:** Login with `requested_sequence = next_expected_seq`. The exchange replays everything after it, so **you never miss a fill**.
* **Idempotency:** a replayed message you've already processed must not be applied twice. The sequence number check guarantees this; test it.
* Heartbeats: send `R` after 1 s of silence; dead link if nothing is received for 3 s.

**DD-41: Sequenced replay on reconnect, combined with cancel-on-disconnect at the exchange.**
* *Why:* while you're disconnected, your resting orders could trade without you knowing. Two defences:
  1. the exchange **cancels your orders when you disconnect** (configurable per session, on by default), which limits the damage;
  2. after reconnecting, the **replay** tells you exactly what filled before the cancel.
* *Interview angle:* "your order connection drops for 2 seconds. What do you know, and how do you rebuild your state?"

### Step 7.2: Order manager and the order state machine

**Build**
* A `Pool<ClientOrder>` (fixed, e.g. 4,096) plus `FlatHashMap<token → index>`.
* **Token format** (14 chars): 2-char firm prefix + 12-char base-36 counter, e.g. `C1000000000A3F`. Unique per day.
* States and allowed transitions (put this table in code as a `constexpr` matrix, and test every illegal transition):

```
PENDING_NEW ──Accepted──► LIVE ──Executed(partial)──► PARTIAL ──Executed(rest)──► FILLED
     │                     │  │                          │
     │                     │  └──send cancel──► PENDING_CANCEL ──Canceled──► CANCELED
     │                     └──send replace──► PENDING_REPLACE ──Replaced──► LIVE (new token)
     └──Rejected──► REJECTED            (fills may still arrive in PENDING_CANCEL/REPLACE!)
```

* **Race 1: a fill arrives after you sent a cancel.** That's normal. Apply the fill. You'll get `Canceled` for the remainder (or nothing, if it fully filled).
* **Race 2: no `Accepted` within 500 ms.** Mark the order `UNKNOWN`, alarm, and count it against open-order limits until resolved. **Never assume** an order didn't reach the exchange.
* **Overfill check:** total executed > ordered quantity → kill switch. It's a should-never-happen that you must detect.

**DD-42: Exchange acknowledgements are the only truth.**
* An order is live only after `Accepted`, cancelled only after `Canceled`.
* *Why:* everything you *sent* might not have arrived. Everything the exchange *says* is authoritative.

### Step 7.3: Positions and PnL (owned by T2)

**Build**
* Per symbol: `position`, `avg_cost`, `realized_pnl`, `fees`.
* `unrealized = position × (mid − avg_cost)`.
* A fee model from config: maker rebate (e.g. −$0.0020 per share) and taker fee (+$0.0030 per share), using the OUCH `Liquidity` flag.
* Worst-case exposure (used by risk):
  * `max_long_if_all_buys_fill = position + open_buy_qty`,
  * `max_short_if_all_sells_fill = position − open_sell_qty`.
* **End-of-day reconciliation:** the exchange can report each session's net position per symbol (control-port command `positions <session>`). `tools/reconcile` compares it with the client's numbers. They must match exactly.

### Step 7.4: The strategy (a market maker with an imbalance signal)

**Build** (per enabled symbol, on every `BookUpdate` for that symbol):
1. Skip if the book isn't `LIVE` or is stale, if the spread is > `max_spread_ticks`, or if it's within 30 s of market close.
2. **Signals:**
   * `mid = (bid + ask) / 2`;
   * `imbalance I = (bid_qty − ask_qty) / (bid_qty + ask_qty)`, in [−1, 1] (positive = more buyers waiting);
   * optional `microprice = (bid × ask_qty + ask × bid_qty) / (bid_qty + ask_qty)`.
   * **Exclude your own resting quantity** from `bid_qty` and `ask_qty` (DD-46).
3. **Fair value:** `fair = mid + α × I × half_spread − κ × position`, where the second term is the **inventory skew**.
4. **Desired quotes:**
   * `bid = floor_to_tick(fair − h)`, `ask = ceil_to_tick(fair + h)`, with `h` = half the quoted width (config);
   * size = `base_size`, reduced as |position| approaches the limit;
   * don't quote the side that would increase a position that's already at its limit.
5. Output a **desired state**: `{symbol, bid_px, bid_qty, ask_px, ask_qty}` or "no quote".

**DD-43: The strategy outputs a *desired state*, and the order manager works out the actions.**
* *Options:* (a) the strategy sends orders and cancels directly (imperative), (b) the strategy says what it *wants* in the market, and a reconciler compares that with what's live and pending, then decides new/cancel/replace.
* *Chosen:* (b).
* *Why:* it's idempotent, it handles races (a pending cancel isn't double-sent), the strategy code stays small and testable, and the kill switch becomes "desired state = empty".
* *Interview angle:* "how do you keep strategy logic separate from order-handling complexity?"

**DD-44: Re-quote hysteresis.**
* Only replace a quote if the desired price differs by ≥ 1 tick **or** the size differs by > 20%, **and** the quote has been live ≥ `min_quote_life` (e.g. 1 ms).
* *Why:* without it, a mid that flickers between two values makes you send thousands of replaces per second. That burns your rate limit and loses your queue position.

**DD-45: A deliberately simple strategy.**
* *Why:* this is a **developer** project. The strategy exists to exercise the system: realistic order flow, fills, risk.
  Say clearly: "I didn't try to find alpha. I built the machinery that a researcher's alpha runs on, and measured it."

**DD-46: Recognise your own orders on the public feed.**
* The OUCH `Accepted` gives your order ref, which matches the ITCH `A` ref. T2 keeps the set of own refs (a small flat set) and tags those book orders as yours.
* *Why:*
  * you can subtract your own size from imbalance (otherwise your own quotes push your signal around);
  * you can estimate your **queue position** (the shares ahead of you at your price), which is a great metric for the dashboard.

### Step 7.5: Pre-trade risk checks

**Build:** `PreTradeRisk::check(const OrderRequest&) -> RiskResult` (an enum, no exceptions). Run the checks **cheapest first** and stop at the first failure:

| # | Check | Typical limit | Notes |
|---|---|---|---|
| 1 | Kill switch not tripped | – | one branch |
| 2 | Feed `LIVE` and fresh (last update < 50 ms ago or heartbeat seen) | 50 ms | DD-27 |
| 3 | Symbol enabled for trading | config | |
| 4 | Quantity in (0, max_order_qty] | 1,000 | "fat finger" |
| 5 | Price is a tick multiple and within the **collar**: \|price − mid\| ≤ max_collar_ticks | 20 ticks | needs a reference price; none → reject |
| 6 | Doesn't cross your own resting opposite order | – | client-side self-trade prevention |
| 7 | **Worst-case position** after this order ≤ max_position (long and short) | 2,000 | includes all open orders, not just filled ones |
| 8 | Gross notional (Σ \|position × price\| + open order notional) ≤ limit | $1M | |
| 9 | Open order count ≤ limit | 50 | |
| 10 | **Rate limit**: token bucket per symbol and global | 100/s per symbol, burst 20 | |
| 11 | Duplicate guard: same side/price/qty within 1 ms | – | catches loops |

Every rejection increments `risk_reject[reason]` and logs a record.

**DD-47: Risk runs synchronously on T2, right before the order is enqueued.**
* *Why:* risk needs the latest positions and open orders, which T2 owns (DD-35). Putting it on another thread means stale data or locks.
  Measure its cost: expect tens of nanoseconds.
* *Interview angle:* "where do risk checks live, and how do you keep them fast?"

**DD-48: Check worst-case exposure, not current position.**
* *Why:* if you're flat with 10 open buy orders of 500, you're **one market move away from +5,000**. Limits must assume every open order fills.

### Step 7.6: Kill switch and "pull quotes"

**Build:** two levels.

| Level | Triggered by | Action | Reset |
|---|---|---|---|
| **Pull quotes** (soft) | feed stale/recovering; spread too wide; near close | desired state = empty for the affected symbols; keep running | automatic, once the condition clears + a 500 ms cool-down |
| **Kill** (hard) | loss > max_daily_loss; > N rejects per minute; overfill; `exec_q` full; position limit breached anyway; gateway down > X s; manual command | block **all** new orders, cancel all open orders, alarm on the dashboard | **manual only** (control-port command `reset-kill`) |

**DD-49: Two levels of "stop".**
* *Why:* a gap in the feed is normal and short. Treating it as a hard kill would make the system useless.
  A loss limit breach is a human decision. Auto-resuming after it is dangerous.

**Done when** (each one is a test, and later a live drill):
* 0 risk breaches over a 10-minute run;
* each limit, forced on purpose, triggers the right rejection;
* a feed blackout pulls quotes within 50 ms and resumes after recovery;
* a manual kill cancels everything within 100 ms;
* disconnect + reconnect: no missed fills, positions reconcile with the exchange.

> **Stage 7 recap:** a reconnecting SoupBinTCP session with sequenced replay; an order state machine that trusts only exchange acks and handles races; positions from private fills with worst-case exposure; a desired-state market maker with hysteresis that ignores its own size; 11 cheap pre-trade checks; soft "pull quotes" and a hard kill switch.

---

## Stage 8: Measurement and optimisation

**Goal:** turn "it's fast" into numbers you can defend. **Size: M.**

### Step 8.1: Timestamp points

Carry the timestamps inside the structs that flow through the queues (`BookUpdate.t0_tsc`, `OrderRequest.t0_tsc`, …):

| Point | Where | Clock |
|---|---|---|
| T0k | kernel receive time (`SO_TIMESTAMPNS`) | realtime ns |
| T0 | `recvmmsg` returned in T1 | TSC |
| T1 | packet sequenced + decoded, pushed to `md_q` | TSC |
| T2 | popped by T2 | TSC |
| T3 | book updated | TSC |
| T4 | strategy decided (desired state changed) | TSC |
| T5 | risk passed, pushed to `order_q` | TSC |
| T6 | popped by T3 | TSC |
| T7 | `send()` returned (bytes handed to the kernel) | TSC |

Record a histogram for every segment (T1−T0, T2−T1, …) and the total.

### Step 8.2: Definitions you must state precisely

* **Internal tick-to-trade** = T7 − T0, only for updates that **caused** an order.
* **Kernel-to-user** = T0 (converted to realtime) − T0k. Shows the socket/scheduler wake-up cost.
* **Exchange-observed reaction time** = OUCH `Accepted.timestamp` − ITCH timestamp of the triggering message. Both are exchange clock, the same machine, so it's valid.
  It includes the relay hop, the network both ways and exchange inbound processing. Report it separately.

**DD-50: Several latency numbers, each precisely defined, instead of one "latency".**
* *Why:* "my system has 5 µs latency" is meaningless without saying from where to where. Interviewers test exactly this.

### Step 8.3: Measurement hygiene (write all of it into `RESULTS.md`)

* **Warm-up:** discard the first 10 s (caches, page faults, CPU frequency ramp-up).
* Use a **recorded capture** (Step 4.4) replayed at a fixed rate, so runs are comparable.
* Repeat each experiment **5 times**; report the median of the p50s and p99s, and the spread.
* Record the environment: CPU model, core count, kernel/WSL version, compiler and flags, config dump, pinning, and whether other apps were open.
* **Pre-fault memory at start-up:** touch every page of pools and rings (and optionally `mlockall`). This avoids page faults on first use, which show up as p99.9 spikes.

### Step 8.4: Profiling

* `perf stat -e cycles,instructions,cache-misses,branch-misses` on a replay run.
* `perf record -g` → find the top 5 functions → a flame graph (optional).
* **WSL2 note:** `perf` may need building for the WSL kernel. Fallbacks: `valgrind --tool=callgrind` (slow but exact) or manual TSC sections.

### Step 8.5: Zero-allocation proof

**Build:** in a test build, replace global `operator new` / `delete` with versions that count calls when a thread-local flag `g_hot_phase` is set.
Set it once the client is `LIVE` and trading; run 60 s of replay; **assert the count is 0.**

**Why:** it turns hot-path rule #1 (§4.2) from a hope into a test.

### Step 8.6: Optimisation experiments (at least 5, logged honestly)

Template for each entry in `OPTIMISATION_LOG.md`:
```
## OPT-03  Batch receive with recvmmsg
Hypothesis: one syscall per packet costs ~1 µs; batching 32 should cut T1 cost per packet.
Change:     recvfrom loop → recvmmsg(32) + MSG_DONTWAIT
Setup:      capture day1.cap at 200k msg/s, 5 runs, pinned cores 2/4/6
Result:     T1−T0 p50 1.9 µs → 0.6 µs; p99 6.1 µs → 2.2 µs; throughput +2.4×
Kept?       Yes.   Side effects: none seen.
```

Good candidates:
1. `recvfrom` → `recvmmsg` batching.
2. epoll wait → busy-poll receive.
3. `std::map` levels → array price ladder (if you started with map).
4. `std::unordered_map` → flat hash map for order refs.
5. Pinning vs no pinning.
6. `-O2` → `-O3 -march=native`, and profile-guided optimisation (`-fprofile-generate/use`).
7. Removing a virtual call or `std::function` in the dispatch path.
8. Prefetching the next order's hash slot.
9. Struct layout: hot fields first, one cache line per order.

**Log the ones that didn't help too.** That shows scientific method, which interviewers respect.

> **Stage 8 recap:** nine timestamp points; precise definitions (internal tick-to-trade, kernel-to-user, exchange-observed); measurement hygiene; profiling; a zero-allocation test; an honest optimisation log.

---

## Stage 9: Determinism, backtesting and CI

**Goal:** the same input always gives the same output, and the same strategy code runs live and in simulation. **Size: M.**

### Step 9.1: Exchange journal and byte-identical replay

**Build**
* The exchange appends every **inbound** event to a journal: `[recv_ns][session_id][len][raw OUCH bytes]`.
  Include connects and disconnects as events too. It writes through an SPSC queue to a writer thread, so the event loop never blocks on disk.
* `exchange --replay journal.bin --capture out.cap`: feeds the journal into the engine with `FakeClock = recv_ns` and writes the ITCH output.
* **Test:** the replayed ITCH stream is **byte-identical** to the live capture `moldcap` recorded (compare message bytes per sequence number).

**DD-51: Journal the inputs, not the outputs ("event sourcing").**
* *Why:* outputs can always be regenerated from inputs plus a deterministic engine (DD-16). This is how real exchanges recover after a crash and how they prove what happened.

### Step 9.2: Client simulation mode (a backtester using the same code)

**Build:** three interfaces at the edges of T2's logic.

| Interface | Live implementation | Sim implementation |
|---|---|---|
| `MarketDataSource` | sequencer + `md_q` | capture-file reader (Step 4.4) |
| `OrderSink` | `order_q` → gateway | `SimExchange` (in-process) |
| `Clock` | TscClock | FakeClock driven by capture timestamps |

* `SimExchange`: our own order is "at the exchange" after `latency_us` (config, e.g. 30 µs).
* **Queue position model:** when our order joins a level, `queue_ahead = level shares at that moment`.
  * `queue_ahead` shrinks when executions at that price happen, and when cancels happen (assume cancels are spread evenly through the queue).
  * We get filled when an execution would pass through our place in the queue.

**DD-52: The same strategy and risk code in live and sim, with only the edges swapped.**
* *Why:* if a backtest uses different code from production, it tests the wrong thing. Firms build "sim/live parity" on purpose.
* *Cost:* the sim's fill model is an approximation. **Write its limits in `DESIGN.md`**: no market impact (our orders don't change other agents' behaviour), simplified queue model, constant latency.

### Step 9.3: Golden test

**Build:** a fixed capture file (small, ~30 s, committed with Git LFS or generated from a fixed seed) + fixed config → run sim mode → hash the full ordered log of order requests and fills → compare with `tests/golden/expected.hash`.
* If any code change alters behaviour, the test fails, and you must **update the hash on purpose** with a commit message explaining why.

### Step 9.4: Live vs sim comparison

**Build:**
1. Run live for 2 minutes while capturing the feed.
2. Replay the same capture in sim mode.
3. Compare the **decisions** (desired states) update by update, up to the first fill difference (after that, the paths diverge, which is expected).

Report "% of decisions identical before first divergence" and explain the differences (timing, latency model).

### Step 9.5: Continuous integration

**Build:** GitHub Actions on `ubuntu-latest`, on every push:
1. build Release, Sanitize and Tsan;
2. unit + component tests;
3. a 60-second fuzz run;
4. golden test;
5. a 30-second integration run (exchange + agents + relay at 1% loss + client) → `bookcheck` + `reconcile` must pass;
6. upload logs and `RESULTS` artifacts.

**DD-53: Keep a `transport = unicast` fallback.**
* *Why:* some environments (certain CI runners, some VMs) don't route multicast. A config switch to send the same MoldUDP64 packets by unicast keeps CI green **without changing any protocol code**.
* *Interview angle:* separating transport from protocol.

> **Stage 9 recap:** journal inputs → byte-identical replay; the same strategy code in live and sim with swappable edges; an honest queue-position fill model; a golden hash test; live/sim comparison; CI with sanitizers and a full integration run.

---

## Stage 10: The demo

**Goal:** a 3-minute show that proves you understand every part. **Size: S–M.**

### Step 10.1: `demo.sh`

* `start` launches, with logs in `run/<timestamp>/` and PIDs saved:
  1. exchange,
  2. lossy relay (1% loss),
  3. agent sim,
  4. client A immediately,
  5. client B after 30 s (late join),
  6. dashboard.
* `stop`: SIGINT everything in reverse order, then wait.
* `drill <name>`: sends control-port commands (see 10.3).
* `verify`: book hashes for both clients, position reconcile, and the counters `unrecovered_gaps = 0`, `crossed_books = 0`, `risk_breaches = 0` → prints PASS or FAIL.
* `report`: runs `latency_report.py` → markdown tables (+ optional PNG plots) into `docs/RESULTS.md`.

### Step 10.2: Dashboard layout (Python `curses`, standard library only)

```
┌ TickToTrade ─── session 20261130A ─── 14:02:11 ──────────────────────────────────────┐
│ EXCHANGE  orders/s 38,210   feed msg/s 121,400   seq 18,442,007   rereq 1,204        │
│ CLIENT A  LIVE   gaps 412 (412 recovered, 0 open)   recovery p99 3.1 ms              │
│ CLIENT B  LIVE   joined late via snapshot (14,882 orders, 0.9 ms)                    │
├ ALPHA (client A) ─────────────────────┬ LATENCY client A (µs)  p50    p99   p99.9 ───┤
│  ASK 150.07   1,200 (4)               │ decode               0.4    1.1    3.0       │
│  ASK 150.06     800 (3)  <- me q:300  │ queue md->trade      0.1    0.3    1.2       │
│  --- spread 0.02  imbalance +0.31 --- │ book + strategy      0.3    0.9    2.4       │
│  BID 150.04     600 (2)  <- me q:0    │ risk                 0.05   0.08   0.2       │
│  BID 150.03   1,500 (6)               │ tick-to-trade        1.9    5.2   14.8       │
├ POSITIONS / RISK ─────────────────────┴──────────────────────────────────────────────┤
│ ALPHA +200  PnL +$41.20   BRAVO -100  PnL -$3.10   open orders 6   rejects: rate 2   │
│ KILL SWITCH: armed    QUOTES: on    last event 14:01:58 pulled quotes (gap)          │
└──────────────────────────────────────────────────────────────────────────────────────┘
```
(The numbers above are placeholders. Show your own.)

### Step 10.3: Failure drills (practise saying what's happening)

| Drill | Command | What the audience sees | What you say |
|---|---|---|---|
| `loss5` | relay `drop 0.05` | gap counter jumps, all recovered, books still match | "MoldUDP64 re-request; we never apply out of order" |
| `burst` | relay `burst 1.0 500` | client goes RECOVERING → snapshot → LIVE | "the gap was outside the retransmit window, so we fell back to snapshot" |
| `blackout` | relay `blackout 3000` | STALE within 1 s, quotes pulled, then resumed | "the heartbeat reveals silence; risk pulls quotes when data is stale" |
| `late` | start client C now | snapshot load time shown | "join multicast first, buffer, then snapshot, so there's guaranteed overlap" |
| `disconnect` | gateway `drop-tcp` | reconnect, replayed messages counted, positions reconcile | "SoupBinTCP sequenced replay + cancel-on-disconnect" |
| `kill` | client `kill` | all orders cancelled < 100 ms, kill banner | "hard kill is manual reset only" |
| `slow` | client `slow-strategy 200us` | `md_q` fills → stale → resync | "every queue has a documented full policy" |
| `restart-exchange` | restart exchange | new session id detected, books reset | "session change = new sequence space" |

### Step 10.4: Documentation and recording

* **README.md:**
  1. one paragraph,
  2. the architecture diagram,
  3. "what's real vs fake" table,
  4. a 4-command quick start,
  5. a headline results table,
  6. links to DESIGN, RESULTS, OPTIMISATION_LOG.
* **DESIGN.md:** every DD in this plan, in your own words, updated with what you actually did.
* **RESULTS.md:** environment + every table + the exact commands.
* **A 3-minute screen recording:**
  * 0:00–0:20 architecture slide;
  * 0:20–1:00 start demo, dashboard tour;
  * 1:00–2:15 three drills (`loss5`, `blackout`, `disconnect`);
  * 2:15–2:45 `verify` PASS + latency report;
  * 2:45–3:00 "what I'd do in production" (kernel bypass, FPGA feed handlers, sharding).

### Step 10.5: Realism proof with real Nasdaq data

* Download one historical ITCH 5.0 file from Nasdaq's public sample server (several GB compressed; you can stream it with `zcat` and stop early).
  In the historical files, each message is preceded by a 2-byte length.
* Write a small `itch_file_reader` that feeds those messages straight into your decoder + book builder, **skipping message types you don't implement** (your decoder's skip-unknown path from Step 1.1 matters here).
* Report:
  * messages per second processed,
  * number of symbols,
  * peak resting orders,
  * zero unknown-ref errors on the message types you do handle,
  * a top-of-book snapshot of one well-known symbol at 10:00:00.

**Why:** one sentence on your CV ("…and the same feed handler processes real Nasdaq TotalView-ITCH 5.0 data at X M msg/s") makes the whole demo credible.

> **Stage 10 recap:** a one-command demo, a live dashboard, eight rehearsed failure drills, docs that explain every decision, a 3-minute recording, and a run on real Nasdaq data.

---

## 16. Testing strategy (all stages)

### 16.1 The test pyramid

| Level | Examples | When it runs |
|---|---|---|
| Unit | endian, codecs (golden bytes), SPSC, pool, hash map, histogram, token bucket, risk checks, order state matrix | every build |
| Fuzz | random bytes into every decoder and `FrameReader` | CI (60 s), nightly (1 h) |
| Component | sequencer fed **scripted packet sequences** (drop 3, reorder 2, duplicate 1, session change…); engine property tests; gateway against a fake exchange | every build |
| Integration | all processes for 30 s at 1% loss → bookcheck + reconcile | CI |
| Golden | sim-mode order-log hash | every build |
| Soak | 1 hour at high intensity: memory flat, no counters drifting | before a release or demo |
| Drills | every row of Step 10.3 | before every demo |

### 16.2 Invariants (check them continuously; violations increment an alarm counter)

1. A book is never crossed after a message is fully applied.
2. Every `E`/`X`/`D`/`U` refers to a known order ref (in `LIVE`).
3. `expected_seq` only ever increases within a session.
4. For every order: executed + cancelled + remaining = original quantity.
5. Client position = exchange's record of the session's position (end of day).
6. Worst-case position never exceeds its limit.
7. Zero hot-path allocations after warm-up.
8. Every message sequence number is applied exactly once.

### 16.3 Scripted sequencer tests (write at least these)

| Script | Expected result |
|---|---|
| 1,2,3,4,5 | applied in order, no requests |
| 1,2,4,5,(3 via re-request) | one request for (3,1); applied 1–5 in order |
| 1,3,2 (reorder) | 2 arrives before the request timer fires → no request needed, or a harmless reply |
| 1,2,2,3 | duplicate dropped |
| 1,2, heartbeat(next=5) | gap 3–4 detected from the heartbeat alone |
| 1, 200 (outside window) | request → no answer → retries → snapshot |
| session A 1–10, session B 1–3 | session change detected, resync |
| request reply lost twice | retries with backoff, recovered on the 3rd |

---

## 17. Environment setup and troubleshooting

### 17.1 Set-up (Windows → WSL2 Ubuntu)

```bash
# in PowerShell (admin):  wsl --install   then reboot, open Ubuntu
sudo apt update
sudo apt install -y build-essential cmake git python3 gdb valgrind
# multicast on loopback
sudo ip link set lo multicast on
sudo ip route add 239.192.0.0/14 dev lo
# bigger UDP receive buffers (fewer self-inflicted drops)
sudo sysctl -w net.core.rmem_max=33554432 net.core.rmem_default=8388608
# check the CPU clock is safe for rdtsc
grep -o -w 'constant_tsc\|nonstop_tsc' /proc/cpuinfo | sort -u
lscpu -e     # physical cores vs hyper-threads, for pinning
```
Put the `ip` and `sysctl` lines in `scripts/setup_host.sh`. WSL resets them on restart.

### 17.2 Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Receiver gets no multicast | `lo` not multicast-enabled, no route, wrong `IP_MULTICAST_IF`, TTL 0 with a different interface | run `setup_host.sh`; set the interface to 127.0.0.1 on both sides |
| Second receiver on the same host gets nothing | no `SO_REUSEADDR`/`SO_REUSEPORT` | set both before `bind` |
| Gaps even with 0% injected loss | socket receive buffer overflow | raise `SO_RCVBUF`/`rmem_max`; check `netstat -su` for receive buffer errors; make T1 faster |
| A TCP message is "corrupted" sometimes | assuming one `recv` = one message | use `FrameReader` (Step 1.3) |
| The program dies with no error when a peer disconnects | `SIGPIPE` | `signal(SIGPIPE, SIG_IGN)` or `MSG_NOSIGNAL` |
| 40 ms latency on small TCP messages | Nagle + delayed ACK | `TCP_NODELAY` |
| p99.9 spikes at start | page faults, cold caches | pre-fault memory, warm-up period |
| Latency numbers jump between runs | other apps, CPU frequency, no pinning | pin, close apps, repeat 5×, report median |
| TSan reports a race in the SPSC ring | a plain (non-atomic) index or the wrong memory order | compare with Step 6.1 line by line |

---

## 18. CV bullets and interview map

### 18.1 CV bullets (fill the X's ONLY with numbers from your `RESULTS.md`)

* **TickToTrade, low-latency trading system** (C++20, Linux) · *github.com/you/ticktotrade*
  * Built an exchange simulator publishing **Nasdaq TotalView-ITCH 5.0** over **MoldUDP64 multicast**, with retransmission, snapshot (GLIMPSE-style) recovery and **SoupBinTCP** order entry; byte-identical replay from an input journal.
  * Wrote a feed handler that recovers from **X% injected packet loss** and late joins with **zero book divergence** (verified by end-of-day book hashes); processes **X M msg/s** and also handles **real Nasdaq ITCH** data.
  * Designed a 3-thread pipeline joined by **lock-free SPSC queues** (acquire/release, cache-line isolation); handoff p99 **X ns vs X µs** for a mutex queue.
  * Measured **tick-to-trade p50 X µs / p99 X µs** across 9 timestamped stages; logged N optimisations (e.g. `recvmmsg` batching cut decode p99 from X to X µs).
  * Implemented 11 pre-trade risk checks (worst-case exposure, price collars, token-bucket throttles), a two-level kill switch, and order reconciliation that survives reconnects.

### 18.2 Interview question → where your answer lives

| Question | Your answer is in |
|---|---|
| Walk me from a packet on the NIC to an order on the wire | §2.3, Stages 5–8, Step 8.1 |
| Your feed drops a packet. What happens? | Step 5.2 (rules 6–7), DD-26/27/28 |
| How do you join a feed late? | Step 5.3, DD-29 |
| Write a lock-free SPSC queue; explain the memory ordering | Step 6.1, DD-31…34 |
| What if a queue fills up? | Step 6.4, DD-38 |
| How do you avoid locks? | DD-35 single writer |
| Why is the matching engine single-threaded? | DD-17, DD-18 |
| What risk checks run before an order leaves? | Step 7.5, DD-47/48 |
| The order connection drops. What do you do? | Step 7.1, DD-41 |
| How did you measure latency? From where to where? | Stage 8, DD-50 |
| How do you parse binary safely and fast? | Stage 1, DD-04, DD-11 |
| How do you make it deterministic / testable? | DD-07, DD-16, DD-51, Stage 9 |
| Why UDP multicast and not TCP for market data? | Stage 3 (one send → all receivers; recovery replaces TCP's retransmits) |
| What would you change for production? | the "what production would do" section of DESIGN.md: kernel bypass (e.g. DPDK/Onload), FPGA feed handlers, `isolcpus`, A/B feed arbitration, hardware timestamps |

**A/B feed arbitration (an extra point to mention):** real exchanges usually publish the same feed twice, on two separate networks ("A" and "B" lines).
Clients take whichever copy of each sequence number arrives first, so most losses never need a re-request. Your relay can simulate it: two relays with independent losses, and the client subscribes to both.
That's a great stretch goal after Stage 5.

---

## 19. Design decision index

| DD | Decision | Stage |
|---|---|---|
| 01 | Multicast in the organization-local range, TTL ≤ 1 | 2.2 |
| 02 | C++20, Linux/WSL2 | 4.2 |
| 03 | No third-party libraries in the trading path | 4.2 |
| 04 | Decode with `memcpy` at fixed offsets, not packed-struct casts | 4.2 |
| 05 | CMake + ctest (with a Makefile fallback) | 0.1 |
| 06 | TSC for measuring, realtime for protocol timestamps | 0.3 |
| 07 | FakeClock from day 1 | 0.3 |
| 08 | Log-bucket histogram | 0.4 |
| 09 | Fixed capacities chosen at start-up | 0.5 |
| 10 | Binary log records formatted off-thread | 0.6 |
| 11 | Templated visitor decoders | 1.1 |
| 12 | Normalize at the edge | 1.1 |
| 13 | ≤ 1,400-byte UDP payloads (no fragmentation) | 1.2 |
| 14 | Fixed-length OUCH-lite | 1.4 |
| 15 | Fake ticker names | 2.1 |
| 16 | Engine = pure function of inputs + clock | 2.2 |
| 17 | One publication order = engine order | 2.3 |
| 18 | Single-threaded exchange (shard by symbol in production) | 3.0 |
| 19 | Flush at end of burst | 3.1 |
| 20 | Silence for out-of-window re-requests | 3.3 |
| 21 | Rate-limit re-requests | 3.3 |
| 22 | Snapshot built in the exchange loop | 3.4 |
| 23 | Separate fault-injecting relay | 3.5 |
| 24 | Hidden fair value drives agents | 4.1 |
| 25 | Agents are real network clients | 4.2 |
| 26 | Never apply out of sequence | 5.2 |
| 27 | Stale book → no trading | 5.2 |
| 28 | Bounded pending buffer → snapshot | 5.2 |
| 29 | Join feed before snapshot | 5.3 |
| 30 | Order-level (MBO) book | 5.4 |
| 31 | Release/acquire ordering | 6.1 |
| 32 | Indices on separate cache lines | 6.1 |
| 33 | Cached opposite index | 6.1 |
| 34 | Non-wrapping 64-bit counters | 6.1 |
| 35 | Single-writer principle | 6.3 |
| 36 | Books + strategy on one thread | 6.3 |
| 37 | Positions only from private fills | 6.3 |
| 38 | Written "queue full" policy per queue | 6.4 |
| 39 | Busy-spin hot threads | 6.5 |
| 40 | Seqlock stats | 6.6 |
| 41 | Sequenced replay + cancel-on-disconnect | 7.1 |
| 42 | Exchange acks are the only truth | 7.2 |
| 43 | Desired-state strategy output | 7.4 |
| 44 | Re-quote hysteresis | 7.4 |
| 45 | Deliberately simple strategy | 7.4 |
| 46 | Recognise own orders on the feed | 7.4 |
| 47 | Synchronous risk on the trading thread | 7.5 |
| 48 | Worst-case exposure limits | 7.5 |
| 49 | Two-level stop (pull quotes vs kill) | 7.6 |
| 50 | Several precisely defined latency numbers | 8.2 |
| 51 | Journal inputs (event sourcing) | 9.1 |
| 52 | Same code live and sim | 9.2 |
| 53 | Unicast transport fallback | 9.5 |

---

## 20. Glossary

| Term | Meaning |
|---|---|
| **ITCH** | Nasdaq's binary market-data message format (order-by-order) |
| **MoldUDP64** | Nasdaq's way of carrying messages over UDP, with sequence numbers and re-requests |
| **SoupBinTCP** | Nasdaq's TCP session layer: login, heartbeats, sequenced messages with replay |
| **OUCH** | Nasdaq's binary order-entry protocol |
| **GLIMPSE** | Nasdaq's snapshot service for (re)building the book |
| **Multicast** | one UDP packet sent to a group address and received by every subscriber |
| **Sequence number** | a message's position in the feed; gaps reveal losses |
| **Gap / re-request** | missing sequence numbers / asking for them again |
| **Snapshot** | the complete current state, used to start or resync |
| **MBO (market by order)** | a book that tracks every individual order |
| **SPSC queue** | single-producer single-consumer lock-free queue |
| **False sharing** | two threads writing different variables on one cache line, slowing each other down |
| **Acquire/release** | memory-ordering rules that make one thread's writes visible to another in the right order |
| **Seqlock** | a lock where readers retry instead of blocking the writer |
| **TSC / rdtsc** | the CPU's cycle counter / the instruction that reads it |
| **Tick-to-trade** | time from market data arriving to your order leaving |
| **Kill switch** | stops all trading and cancels all orders |
| **Price collar** | rejects prices too far from a reference price |
| **Token bucket** | a rate limiter: tokens refill at a fixed rate; each order uses one |
| **Inventory skew** | shifting your quotes to reduce your position |
| **Order-book imbalance** | (bid qty − ask qty) / (bid qty + ask qty) |
| **Queue position** | how many shares are ahead of your order at its price |
| **Event sourcing** | storing inputs so the state can be rebuilt by replaying them |
| **Kernel bypass** | reading network packets in user space without the OS (e.g. DPDK, Onload) |

---

## 21. References

Read the original specs while you build. They're short, and quoting them in interviews impresses people.

* Nasdaq TotalView-ITCH 5.0: https://nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/NQTVITCHspecification.pdf
* MoldUDP64: http://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/moldudp64.pdf
  (a clear alternative from another exchange: https://www.japannext.co.jp/pub_data/pub_onboarding/JNX_MoldUDP64_Specification_1.01.pdf)
* SoupBinTCP: https://NASDAQTrader.com/content/technicalsupport/specifications/dataproducts/soupbintcp.pdf
* OUCH 4.2: https://nasdaqtrader.com/content/technicalsupport/specifications/TradingProducts/OUCH4.2.pdf
* GLIMPSE 5.0: https://NASDAQTrader.com/content/technicalsupport/specifications/dataproducts/NQGlimpseSpecification.pdf
* Historical ITCH sample files: https://emi.nasdaq.com/ITCH/
* NSE tick-by-tick (MTBT) feed spec: a real-world example of the same multicast + sequence + TCP-recovery design. Search "NSE MTBT API specification".
* Book: Sourav Ghosh, *Building Low Latency Applications with C++* (Packt, 2023). It builds a similar ecosystem and is a good companion.

---

### Final recap (read this the night before an interview)

```
REAL FORMATS   ITCH 5.0 inside MoldUDP64 (multicast)  |  OUCH-lite inside SoupBinTCP  |  GLIMPSE-like snapshot
EXCHANGE       1 thread epoll; engine = pure fn of inputs+clock; seq number = truth; flush at end of burst;
               retransmit ring + rate-limited re-requests; in-loop snapshot; input journal -> byte-identical replay
NETWORK        lossy relay: drop / burst / reorder / dup / delay / blackout (seeded); <=1400B packets
FEED HANDLER   6 sequencer rules; never apply out of order; stale => no trading; bounded buffer => snapshot;
               join BEFORE snapshot; order-level book; end-of-day book hashes
THREADS        T1 net -> SPSC -> T2 book+strategy+risk -> SPSC -> T3 gateway -> SPSC back; single writer;
               release/acquire, separate cache lines, cached indices; written full-policy per queue; spin + pin
TRADING        desired-state market maker (imbalance + inventory skew, hysteresis, ignores own size);
               11 risk checks cheapest-first on worst-case exposure; pull-quotes vs hard kill
SESSIONS       SoupBinTCP replay from last seq + cancel-on-disconnect; exchange acks are the only truth
MEASURE        9 timestamps; internal tick-to-trade / kernel-to-user / exchange-observed; warm-up, 5 runs,
               median p99; zero-alloc test; honest optimisation log
PROOF          sanitizers + fuzz + scripted sequencer tests + golden hash + CI + drills + real Nasdaq data
```
