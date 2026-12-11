// TickToTrade trading client (Stages 5-8). Five threads joined only by SPSC rings (DD-35):
//   T1 net      : feed handler (recvmmsg, sequencer, re-request, snapshot), ITCH decode -> md_q
//   T2 trading  : books + strategy + risk + order manager + positions        -> order_q
//   T3 gateway  : SoupBinTCP/OUCH session                                    -> exec_q (to T2)
//   T4 logger   : drains one log ring per thread, formats, writes the file
//   T5 stats    : (main thread) seqlock stats snapshot in shm + control port
// Queue-full policies (DD-38): md_q full -> T1 marks feed broken and resyncs via snapshot;
// order_q full -> T2 rejects the order internally; exec_q full -> kill switch; log full -> drop.
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <sys/socket.h>
#include <poll.h>
#include <immintrin.h>

#include <atomic>
#include <cinttypes>
#include <cstdio>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "client/feed_handler.h"
#include "client/gateway.h"
#include "client/md_event.h"
#include "client/trading_core.h"
#include "client/types.h"
#include "common/alloc_check.h"
#include "common/atomic_stats.h"
#include "common/clock.h"
#include "common/config.h"
#include "common/log.h"
#include "common/spsc_ring.h"
#include "common/stats.h"
#include "common/symbols.h"

using namespace ttt;
using namespace ttt::client;

static std::atomic<int> g_sig{0};
static void on_sig(int) { g_sig.fetch_add(1); }

enum class CmdType : uint8_t { Kill = 1, ResetKill, DropTcp, SlowStrategy, WriteEod, Resync };
struct Cmd { CmdType type; uint64_t arg; };

struct Shared {
    SpscRing<MdEvent, 1 << 14> md_q;  // 16k events: ample for a healthy T2; small enough that the slow drill overflows quickly
    SpscRing<OrderRequest, 4096> order_q;
    SpscRing<ExecEvent, 1 << 16> exec_q;
    SpscRing<Cmd, 64> cmd_t1, cmd_t2, cmd_t3;
    std::atomic<bool> stop{false}, t2_done{false}, resync_req{false}, hot{false}, feed_broken{false};
    TscClock clk;
    Logger logger;
    LogRing *ring_t1 = nullptr, *ring_t2 = nullptr, *ring_t3 = nullptr;
    AtomicStats t1s{128}, t3s{64};
    Histogram h_decode, h_k2u, h_recovery, h_snapshot;
    std::atomic<uint64_t> t1_alloc_ok{0};
};

static void pin(int core) {
    if (core < 0) return;
    cpu_set_t s; CPU_ZERO(&s); CPU_SET(core, &s);
    if (pthread_setaffinity_np(pthread_self(), sizeof s, &s) != 0) std::fprintf(stderr, "WARNING: cannot pin to core %d\n", core);
}
static inline void idle(bool spin) { if (spin) _mm_pause(); else std::this_thread::sleep_for(std::chrono::microseconds(50)); }

// ======================================================================================
// T1: feed handler output -> md_q
// ======================================================================================
struct T1Out {
    Shared* sh;
    bool overflow = false, pending_reset = false;
    uint64_t md_full = 0, msgs = 0, last_pkt_t0 = 0;
    FeedState pending_state_v = FeedState::Init; bool pending_state = false, pending_stale = false;

    bool push(MdEvent& ev) {
        ev.t1_tsc = rdtsc();
        if (sh->md_q.try_push(ev)) return true;
        ++md_full;
        return false;
    }
    void on_md(uint64_t seq, const uint8_t* m, uint16_t len, bool snap, const PacketCtx& ctx) {
        if (overflow || pending_reset) return;  // book downstream is already broken; resync pending
        MdEvent ev;
        if (!decode_md(m, len, ev)) return;
        ev.seq = seq; ev.from_snapshot = snap; ev.t0_tsc = ctx.t0_tsc;
        if (!snap && ctx.t0_tsc != last_pkt_t0) {
            last_pkt_t0 = ctx.t0_tsc;
            if (ctx.kernel_ns && ctx.t0_real > ctx.kernel_ns) sh->h_k2u.record(ctx.t0_real - ctx.kernel_ns);
        }
        if (!push(ev)) { overflow = true; log_event(sh->ring_t1, LogLevel::Error, EV_MDQ_FULL); return; }
        ++msgs;
        if (!snap) sh->h_decode.record(sh->clk.ticks_to_ns(ev.t1_tsc - ctx.t0_tsc));
    }
    bool ready = false;  // book complete (snapshot loaded, or started at seq 1)
    void on_reset() {
        overflow = false; ready = false;
        MdEvent ev{}; ev.kind = MdKind::Reset;
        pending_reset = !push(ev);
    }
    void on_state(FeedState s, bool stale) {
        if (s == FeedState::Live && !ready) {  // started at seq 1 without a snapshot: the empty book is complete
            MdEvent d{}; d.kind = MdKind::SnapshotDone; ready = push(d);
        }
        MdEvent ev{}; ev.kind = MdKind::State; ev.shares = uint32_t(s); ev.price = stale ? 1 : 0;
        if (!push(ev)) { pending_state = true; pending_state_v = s; pending_stale = stale; }
        log_event(sh->ring_t1, LogLevel::Info, EV_FEED_STATE, uint64_t(s), stale);
    }
    void on_recovered(uint64_t ns) { sh->h_recovery.record(ns); log_event(sh->ring_t1, LogLevel::Info, EV_RECOVERED, ns); }
    void on_snapshot_done(uint64_t next, uint64_t orders, uint64_t ns) {
        sh->h_snapshot.record(ns);
        ready = true;
        MdEvent ev{}; ev.kind = MdKind::SnapshotDone; ev.seq = next; ev.shares = uint32_t(orders); ev.price = uint32_t(ns / 1000);
        if (!push(ev)) overflow = true;
        log_event(sh->ring_t1, LogLevel::Info, EV_SNAPSHOT, next, orders, ns / 1000);
    }
};

static const char* kT1Names[] = {"state", "stale", "expected_seq", "high_seq", "packets", "msgs_applied", "dup_msgs", "dup_packets",
                           "gaps", "gaps_recovered", "gap_msgs_requested", "requests_sent", "retries", "snapshots_started",
                           "snapshots_done", "snapshot_failures", "session_changes", "pending_overflow", "retry_exhausted",
                           "stale_events", "pending_max", "md_q_full", "recv_calls", "recovery_packets", "snapshot_orders_last",
                           "snapshot_us_last", "session_lo", "session_hi", "eos", "heartbeats", "md_q_depth", "gaps_to_snapshot"};

static void t1_main(Shared* sh, const Config* cfg, int core, bool spin) {
    pin(core);
    T1Out out{sh};
    FeedConfig fc;
    fc.feed = cfg->get_str("client_feed", "239.192.1.2:30002");
    fc.iface = cfg->get_str("md_iface", "127.0.0.1");
    fc.rerequest = cfg->get_str("rerequest_port", "127.0.0.1:30300");
    fc.snapshot = cfg->get_str("snapshot_port", "127.0.0.1:30200");
    fc.user = cfg->get_str("client_user", "CLA001"); fc.password = cfg->get_str("password", "pass");
    fc.batch = int(cfg->get_int("recv_batch", 32));
    fc.seq.stale_ns = uint64_t(cfg->get_int("stale_ms", 600)) * 1000000ULL;
    fc.seq.snapshot_timeout_ns = uint64_t(cfg->get_int("snapshot_timeout_ms", 2000)) * 1000000ULL;
    fc.seq.retry_base_ns = uint64_t(cfg->get_int("rerequest_timeout_ms", 5)) * 1000000ULL;
    fc.seq.max_retries = uint32_t(cfg->get_int("rerequest_retries", 5));
    fc.seq.pending_capacity = uint32_t(cfg->get_int("pending_capacity", 65536));
    fc.seq.max_request = uint16_t(cfg->get_int("rerequest_max", 1000));
    fc.seq.start_from_seq1 = cfg->get_bool("start_from_seq1", false);
    auto fh = std::make_unique<FeedHandler<T1Out>>(out, fc);
    fh->open();
    auto& sq = fh->sequencer();
    AtomicStats& s = sh->t1s;
    bool eos_sent = false, broken = false;
    uint64_t seen_session_changes = 0;
    uint64_t last_stats = 0, last_forced = 0;
    while (!sh->stop.load(std::memory_order_relaxed)) {
        uint64_t now = mono_ns();
        if (sh->hot.load(std::memory_order_relaxed)) g_hot_phase = true;
        int n = fh->poll(now);
        if (out.pending_reset) out.on_reset();
        if (out.pending_state) { out.pending_state = false; out.on_state(out.pending_state_v, out.pending_stale); }
        // md_q full (DD-38): the downstream book is now wrong. Mark the feed broken (T2 stops
        // trading at once), keep sequencing, let T2 drain, THEN resync via snapshot - never a storm.
        if ((out.overflow || sh->resync_req.exchange(false)) && !broken) { broken = true; sh->feed_broken.store(true); }
        if (broken && sh->md_q.size_approx() < sh->md_q.capacity() / 4 && now - last_forced >= 500000000ULL) {
            broken = false; last_forced = now; out.overflow = false;
            fh->force_snapshot(now);
            sh->feed_broken.store(false);
        }
        Cmd c;
        while (sh->cmd_t1.try_pop(c)) if (c.type == CmdType::Resync) fh->force_snapshot(now);
        if (sq.stats().session_changes != seen_session_changes) { seen_session_changes = sq.stats().session_changes; eos_sent = false; }
        if (!eos_sent && sq.end_of_session() && sq.caught_up()) {
            MdEvent ev{}; ev.kind = kMdEndOfSession; ev.seq = sq.expected(); ev.shares = uint32_t(sq.stats().gaps);
            ev.price = uint32_t(sq.stats().gaps_recovered + sq.stats().gaps_to_snapshot);
            if (out.push(ev)) eos_sent = true;
        }
        if (now - last_stats > 50000000) {
            last_stats = now;
            g_hot_phase = false;
            auto& st = sq.stats(); auto& fs = fh->stats();
            uint64_t sess_lo = 0, sess_hi = 0; std::memcpy(&sess_lo, sq.session().c, 8); std::memcpy(&sess_hi, sq.session().c + 8, 2);
            uint64_t v[] = {uint64_t(sq.state()), sq.stale(), sq.expected(), sq.high(), st.packets, st.msgs_applied, st.dup_msgs,
                            st.dup_packets, st.gaps, st.gaps_recovered, st.gap_msgs_requested, st.requests_sent, st.retries,
                            st.snapshots_started, st.snapshots_done, st.snapshot_failures, st.session_changes, st.pending_overflow,
                            st.retry_exhausted, st.stale_events, st.pending_max, out.md_full, fs.recv_calls, fs.recovery_packets,
                            fs.snapshot_orders_last, fs.snapshot_ns_last / 1000, sess_lo, sess_hi, sq.end_of_session(), st.heartbeats,
                            sh->md_q.size_approx(), st.gaps_to_snapshot};
            for (int i = 0; i < int(sizeof v / sizeof v[0]); ++i) s.set(i, v[i]);
        }
        if (!n) idle(spin);
    }
    g_hot_phase = false;
}

// ======================================================================================
// T2: trading
// ======================================================================================
struct T2Sink {
    Shared* sh;
    bool send(const OrderRequest& r) { return sh->order_q.try_push(r); }
    uint64_t tsc() const { return rdtsc(); }
    void log(uint16_t ev, uint64_t a0 = 0, uint64_t a1 = 0, uint64_t a2 = 0, uint64_t a3 = 0, uint64_t a4 = 0, uint64_t a5 = 0) {
        log_event(sh->ring_t2, LogLevel::Info, ev, a0, a1, a2, a3, a4, a5);
    }
    bool log_decisions = false;
    void decision(uint64_t seq, uint16_t loc, const Desired& d) {
        if (log_decisions) log_event(sh->ring_t2, LogLevel::Debug, EV_DECISION, seq, loc, d.bid_px, d.bid_qty, d.ask_px, d.ask_qty);
    }
    void request_resync() { sh->resync_req.store(true); }
};

static CoreConfig core_config(const Config& cfg) {
    CoreConfig c;
    c.name = cfg.get_str("client_name", "A");
    c.trade_symbols = cfg.get_list("client_trade_symbols", "ALPHA,BRAVO,CHRLY,DELTA");
    c.strat.alpha = cfg.get_double("strat_alpha", 0.5);
    c.strat.kappa_ticks_per_share = cfg.get_double("strat_kappa_ticks", 0.002);
    c.strat.half_width_ticks = cfg.get_double("strat_half_width_ticks", 2);
    c.strat.base_size = uint32_t(cfg.get_int("strat_base_size", 100));
    c.strat.max_spread_ticks = uint32_t(cfg.get_int("strat_max_spread_ticks", 12));
    c.strat.max_position = cfg.get_int("risk_max_position", 2000);
    c.min_quote_life_ns = uint64_t(cfg.get_int("strat_min_quote_life_us", 1000)) * 1000ULL;
    c.pull_grace_ns = uint64_t(cfg.get_int("pull_grace_ms", 5)) * 1000000ULL;
    c.unpull_cooldown_ns = uint64_t(cfg.get_int("unpull_cooldown_ms", 500)) * 1000000ULL;
    c.requote_ticks = uint32_t(cfg.get_int("strat_requote_ticks", 1));
    c.risk.max_order_qty = uint32_t(cfg.get_int("risk_max_order_qty", 1000));
    c.risk.collar_ticks = uint32_t(cfg.get_int("risk_collar_ticks", 20));
    c.risk.max_position = cfg.get_int("risk_max_position", 2000);
    c.risk.max_notional = uint64_t(cfg.get_int("risk_max_notional", 1000000)) * 10000ULL;
    c.risk.max_open_orders = int(cfg.get_int("risk_max_open_orders", 50));
    c.risk.rate_per_symbol = uint64_t(cfg.get_int("risk_rate_per_symbol", 100));
    c.risk.rate_burst = uint64_t(cfg.get_int("risk_rate_burst", 20));
    c.risk.global_rate = uint64_t(cfg.get_int("risk_global_rate", 400));
    c.max_daily_loss = cfg.get_int("risk_max_daily_loss", 5000) * 10000;
    c.max_rejects_per_min = uint64_t(cfg.get_int("risk_max_rejects_per_min", 50));
    c.gw_down_kill_ns = uint64_t(cfg.get_int("risk_gateway_down_kill_s", 10)) * 1000000000ULL;
    c.fees.maker_per_share = int64_t(cfg.get_double("fee_maker_per_share", -0.002) * 10000.0 - 0.5);
    c.fees.taker_per_share = int64_t(cfg.get_double("fee_taker_per_share", 0.003) * 10000.0 + 0.5);
    c.user = cfg.get_str("client_user", "CLA001");
    c.book_max_orders = uint32_t(cfg.get_int("book_max_orders", 65536));
    c.conflate = cfg.get_bool("t2_conflate", true);
    c.eod_path = cfg.get_str("client_eod", cfg.get_str("log_dir", "run") + "/client_" + c.name + "_eod.txt");
    return c;
}

static void t2_main(Shared* sh, TradingCore<T2Sink>* core, int core_id, bool spin) {
    pin(core_id);
    uint64_t now = mono_ns();
    core->start(now);
    bool shutting = false;
    uint64_t deadline = 0, last_timer = 0;
    MdEvent ev; ExecEvent ex; Cmd c;
    while (true) {
        now = mono_ns();
        if (sh->hot.load(std::memory_order_relaxed)) g_hot_phase = true;
        if (sh->stop.load(std::memory_order_relaxed) && !shutting) {
            shutting = true; deadline = now + 2000000000ULL;  // wait for cancel acks, max 2 s
            core->shutdown_cancel_all(now);
        }
        if (shutting && (core->active_orders() == 0 || now > deadline)) break;
        int work = 0;
        int md = 0;
        for (; md < 64 && sh->md_q.try_pop(ev); ++md) core->on_md(ev, now, rdtsc());
        if (md) { core->flush_updates(now); work += md; }  // conflation: strategy once per touched symbol
        core->set_feed_broken(sh->feed_broken.load(std::memory_order_relaxed), now);
        for (int i = 0; i < 64 && sh->exec_q.try_pop(ex); ++i, ++work) core->on_exec(ex, now);
        while (sh->cmd_t2.try_pop(c)) {
            g_hot_phase = false;
            switch (c.type) {
                case CmdType::Kill: core->manual_kill(now); break;
                case CmdType::ResetKill: core->reset_kill(now); break;
                case CmdType::SlowStrategy: core->set_slow_strategy_ns(c.arg); break;
                case CmdType::WriteEod: core->write_eod(); break;
                default: break;
            }
        }
        if (now - last_timer >= 1000000) {
            last_timer = now;
            if (sh->t3s.get(0)) core->trip_exec_queue_full(now);  // exec_q overflowed in T3
            core->on_timer(now);
        }
        if (!work) idle(spin);
    }
    g_hot_phase = false;
    core->write_eod();
    sh->t2_done.store(true);
}

// ======================================================================================
// T3: gateway
// ======================================================================================
struct T3Env {
    Shared* sh;
    bool pop_order(OrderRequest& r) { return sh->order_q.try_pop(r); }
    bool push_exec(const ExecEvent& e) { return sh->exec_q.try_push(e); }
    uint64_t tsc() const { return rdtsc(); }
};

static const char* kT3Names[] = {"exec_overflow", "soup_state", "next_expected", "logins", "disconnects", "seq_msgs", "dup_skipped",
                    "sent_new", "sent_cancel", "sent_replace", "not_logged_in", "connects", "hb_sent", "hb_rx", "bytes_out"};

static void t3_main(Shared* sh, Gateway<T3Env>* gw, int core, bool spin) {
    pin(core);
    AtomicStats& s = sh->t3s;
    uint64_t last_stats = 0;
    while (!sh->t2_done.load(std::memory_order_acquire)) {
        uint64_t now = mono_ns();
        if (sh->hot.load(std::memory_order_relaxed)) g_hot_phase = true;
        gw->poll(now);
        Cmd c;
        while (sh->cmd_t3.try_pop(c)) if (c.type == CmdType::DropTcp) gw->drop_connection(now);
        if (now - last_stats > 50000000) {
            last_stats = now;
            auto& ss = gw->soup().stats(); auto& gs = gw->stats();
            uint64_t v[] = {gs.exec_overflow, uint64_t(gw->soup().state()), gw->soup().next_expected(), ss.logins, ss.disconnects,
                            ss.seq_msgs, ss.dup_skipped, gs.sent_new, gs.sent_cancel, gs.sent_replace, gs.not_logged_in,
                            ss.connects, ss.heartbeats_sent, ss.heartbeats_rx, ss.bytes_out};
            for (int i = 0; i < int(sizeof v / sizeof v[0]); ++i) s.set(i, v[i]);
        }
        idle(spin);
    }
    g_hot_phase = false;
    gw->logout();
    gw->close();
}

// ======================================================================================
// T5 (main): stats + control
// ======================================================================================
int main(int argc, char** argv) {
    signal(SIGINT, on_sig); signal(SIGTERM, on_sig); signal(SIGPIPE, SIG_IGN);
    Config cfg = config_from_args(argc, argv);
    auto sh = std::make_unique<Shared>();
    TscClock::check_cpu_flags();
    sh->clk.calibrate(200);
    std::string name = cfg.get_str("client_name", "A");
    std::string logdir = cfg.get_str("log_dir", "run");
    bool spin = cfg.get_bool("client_spin", true);
    std::vector<int> cores;
    for (auto& c : cfg.get_list("client_cores", "2,4,6")) cores.push_back(std::stoi(c));
    while (cores.size() < 3) cores.push_back(-1);

    // Logger (T4)
    std::vector<LogEvent> evs;
    for (auto& [id, fmt] : log_formats()) evs.push_back({id, fmt});
    sh->logger.set_events(evs);
    sh->ring_t1 = sh->logger.make_ring("T1");
    sh->ring_t2 = sh->logger.make_ring("T2");
    sh->ring_t3 = sh->logger.make_ring("T3");
    sh->logger.open(logdir + "/client_" + name + ".log", &sh->clk);

    CoreConfig cc = core_config(cfg);
    cc.token_base = (WallClock::ns_since_midnight() / 1000000ULL + 1) * 1000000ULL;  // unique across restarts
    T2Sink t2sink{sh.get()};
    t2sink.log_decisions = cfg.get_bool("log_decisions", false);
    auto core = std::make_unique<TradingCore<T2Sink>>(cc, t2sink, &sh->clk);

    SoupClientConfig sc;
    sc.server = cfg.get_str("order_port", "127.0.0.1:30100");
    sc.user = cfg.get_str("client_user", "CLA001"); sc.password = cfg.get_str("password", "pass");
    sc.timeout_ns = uint64_t(cfg.get_int("soup_timeout_ms", 3000)) * 1000000ULL;
    sc.heartbeat_ns = uint64_t(cfg.get_int("soup_heartbeat_ms", 1000)) * 1000000ULL;
    sc.first_login_seq = uint64_t(cfg.get_int("client_first_login_seq", 1));
    std::string prefix = cfg.get_str("client_token_prefix", "CA");
    std::vector<std::string> syms; for (auto& s : load_symbols(cfg)) syms.push_back(s.name);
    T3Env t3env{sh.get()};
    auto gw = std::make_unique<Gateway<T3Env>>(t3env, sc, prefix.c_str(), syms, &sh->clk);

    sh->logger.write_text("--- config used ---\n" + cfg.dump_used() + "-------------------\n");
    sh->logger.start();
    sh->md_q.prefault(); sh->exec_q.prefault(); sh->order_q.prefault();
    core->books().prefault();

    for (auto* n : kT1Names) sh->t1s.add(n);  // register names before the threads start
    for (auto* n : kT3Names) sh->t3s.add(n);

    // Start order (Step 6.5): logger, stats; gateway connects; feed joins + snapshots; T2 quotes
    // only when the feed is LIVE and the gateway is LOGGED_IN (TradingCore::tradable()).
    std::thread t3(t3_main, sh.get(), gw.get(), cores[2], spin);
    std::thread t1(t1_main, sh.get(), &cfg, cores[0], spin);
    std::thread t2(t2_main, sh.get(), core.get(), cores[1], spin);

    // Stats snapshot via seqlock shm (Step 6.6).
    StatsWriter sw;
    std::vector<std::pair<int, std::pair<AtomicStats*, int>>> map;
    auto reg = [&](const std::string& pfx, AtomicStats& a) {
        for (size_t i = 0; i < a.size(); ++i) map.push_back({sw.add(pfx + a.name(i)), {&a, int(i)}});
    };
    reg("t1_", sh->t1s); reg("", core->stats()); reg("t3_", sh->t3s);
    struct H { const char* n; Histogram* h; };
    std::vector<H> hs = {{"decode", &sh->h_decode}, {"k2u", &sh->h_k2u}, {"queue_md", &core->h_queue_md()},
                         {"book", &core->h_book()}, {"strategy", &core->h_strategy()}, {"risk", &core->h_risk()},
                         {"queue_order", &gw->h_queue_order()}, {"send", &gw->h_send()}, {"t2t", &gw->h_t2t()},
                         {"exch_reaction", &core->h_exch_reaction()}, {"recovery", &sh->h_recovery}, {"snapshot", &sh->h_snapshot},
                         {"book_all", &core->h_book_all()}};
    std::vector<int> hidx;
    for (auto& h : hs) for (auto* f : {"_p50", "_p99", "_p999", "_max", "_count"}) hidx.push_back(sw.add(std::string("lat_") + h.n + f));
    int i_name = sw.add("name"), i_logdrop = sw.add("dropped_logs"), i_alloc = sw.add("hot_allocs"), i_alloc_on = sw.add("alloc_check"),
        i_hot = sw.add("hot_phase"), i_ts = sw.add("updated_ns");
    std::string shm = cfg.get_str("client_stats_shm", "ttt_client_" + name);
    if (!sw.open(shm)) std::fprintf(stderr, "WARNING: stats shm unavailable\n");

    auto ca = net::Addr::parse(cfg.get_str("client_control", "127.0.0.1:30910"));
    int cfd = net::udp_bind(ca.ip(), ca.port());
    uint64_t warmup_ns = uint64_t(cfg.get_int("warmup_s", 0)) * 1000000000ULL, start_ns = mono_ns();
    bool warm_reset_done = false;
    uint64_t hot_after_ns = uint64_t(cfg.get_int("hot_phase_after_s", 5)) * 1000000000ULL, live_since = 0;
    std::fprintf(stderr, "client %s: user %s feed %s cores %d/%d/%d spin %d control %s shm /%s\n", name.c_str(), sc.user.c_str(),
                 cfg.get_str("client_feed", "239.192.1.2:30002").c_str(), cores[0], cores[1], cores[2], spin, ca.str().c_str(), shm.c_str());

    while (true) {
        if (g_sig.load() && !sh->stop.load()) sh->stop.store(true);  // SIGINT: handler only sets a flag
        if (sh->t2_done.load()) break;
        pollfd p{cfd, POLLIN, 0};
        if (poll(&p, 1, 50) > 0) {
            char b[256]; sockaddr_in from{}; socklen_t fl = sizeof from;
            ssize_t n = recvfrom(cfd, b, sizeof b - 1, 0, reinterpret_cast<sockaddr*>(&from), &fl);
            if (n > 0) {
                b[n] = 0; std::istringstream is(b); std::string cmd; is >> cmd; std::ostringstream rep;
                if (cmd == "kill") { sh->cmd_t2.try_push({CmdType::Kill, 0}); rep << "kill sent"; }
                else if (cmd == "reset-kill") { sh->cmd_t2.try_push({CmdType::ResetKill, 0}); rep << "reset-kill sent"; }
                else if (cmd == "drop-tcp") { sh->cmd_t3.try_push({CmdType::DropTcp, 0}); rep << "drop-tcp sent"; }
                else if (cmd == "slow-strategy") { double us = 0; is >> us; sh->cmd_t2.try_push({CmdType::SlowStrategy, uint64_t(us * 1000)}); rep << "slow-strategy " << us << "us"; }
                else if (cmd == "eod") { sh->cmd_t2.try_push({CmdType::WriteEod, 0}); rep << "eod requested"; }
                else if (cmd == "resync") { sh->cmd_t1.try_push({CmdType::Resync, 0}); rep << "resync requested"; }
                else if (cmd == "stop") { sh->stop.store(true); rep << "stopping"; }
                else if (cmd == "status") {
                    auto& cs = core->stats();
                    rep << "client " << name << " feed " << to_string(FeedState(sh->t1s.get(0))) << (sh->t1s.get(1) ? " STALE" : "")
                        << " expected " << sh->t1s.get(2) << " gaps " << sh->t1s.get(8) << "/" << sh->t1s.get(9) << " snapshots "
                        << sh->t1s.get(14) << " gw " << to_string(SoupState(sh->t3s.get(1))) << " orders " << cs.get(8)
                        << " fills " << cs.get(11) << " open " << cs.get(14) << " kill " << cs.get(4) << " pulled " << cs.get(6)
                        << " pnl$ " << double(int64_t(cs.get(22))) / 10000.0 << " t2t_p50_ns " << gw->h_t2t().percentile(50)
                        << " t2t_p99_ns " << gw->h_t2t().percentile(99) << " hot_allocs " << hot_allocs();
                } else rep << "commands: status kill reset-kill drop-tcp slow-strategy <us> eod resync stop";
                rep << "\n"; std::string r = rep.str();
                sendto(cfd, r.data(), r.size(), 0, reinterpret_cast<sockaddr*>(&from), fl);
            }
        }
        // Measurement hygiene (Step 8.3): discard the warm-up period once.
        if (!warm_reset_done && warmup_ns && mono_ns() - start_ns > warmup_ns) {
            warm_reset_done = true;
            for (auto& h : hs) h.h->reset();
        }
        // Hot phase (zero-allocation window) starts N s after the client is LIVE and trading.
        uint64_t now = mono_ns();
        bool live = sh->t1s.get(0) == uint64_t(FeedState::Live) && sh->t3s.get(1) == uint64_t(SoupState::LoggedIn);
        if (live && !live_since) live_since = now;
        if (!live) live_since = 0;
        if (live_since && now - live_since > hot_after_ns && !sh->hot.load()) sh->hot.store(true);

        for (auto& [idx, src] : map) sw.set(idx, src.first->get(src.second));
        size_t k = 0;
        for (auto& h : hs) {
            sw.set(hidx[k++], h.h->percentile(50)); sw.set(hidx[k++], h.h->percentile(99)); sw.set(hidx[k++], h.h->percentile(99.9));
            sw.set(hidx[k++], h.h->max()); sw.set(hidx[k++], h.h->count());
        }
        sw.set_str(i_name, name.c_str(), name.size() < 8 ? name.size() : 8);
        sw.set(i_logdrop, sh->logger.dropped()); sw.set(i_alloc, hot_allocs()); sw.set(i_alloc_on, alloc_check_enabled());
        sw.set(i_hot, sh->hot.load()); sw.set(i_ts, realtime_ns());
        sw.publish();
    }
    sh->stop.store(true);
    t2.join(); t1.join(); t3.join();
    sh->logger.stop();

    // Final latency report next to the log (Stage 8).
    std::string rp = logdir + "/client_" + name + "_latency.txt";
    if (std::FILE* f = std::fopen(rp.c_str(), "w")) {
        std::fprintf(f, "segment count p50_ns p99_ns p999_ns max_ns\n");
        for (auto& h : hs)
            std::fprintf(f, "%s %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 "\n", h.n, h.h->count(), h.h->percentile(50),
                         h.h->percentile(99), h.h->percentile(99.9), h.h->max());
        std::fprintf(f, "hot_allocs %" PRIu64 " alloc_check %d dropped_logs %" PRIu64 "\n", hot_allocs(), alloc_check_enabled() ? 1 : 0,
                     sh->logger.dropped());
        std::fclose(f);
    }
    std::fprintf(stderr, "client %s: exit. orders %" PRIu64 " fills %" PRIu64 " pnl $%.2f hot_allocs %" PRIu64 "\n", name.c_str(),
                 core->orders_sent(), core->fills(), double(core->total_pnl()) / 10000.0, hot_allocs());
    return 0;
}
