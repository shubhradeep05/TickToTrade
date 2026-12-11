// Backtester (Step 9.2, DD-52): the SAME TradingCore (strategy, risk, order manager, positions)
// and the SAME Sequencer as live, with only the edges swapped:
//   MarketDataSource : capture file -> Sequencer        (live: sockets -> Sequencer -> md_q)
//   OrderSink        : SimExchange (queue-position model) (live: order_q -> gateway)
//   Clock            : FakeClock = capture timestamps    (live: monotonic clock + TSC)
// Output: a hash of the full ordered log of order requests and fills (golden test, Step 9.3),
// and optionally every desired-state decision (live vs sim comparison, Step 9.4).
//   backtest --config demo.conf --cap day.cap [--decisions out.txt] [--orderlog out.txt] [key=value ...]
#include <cinttypes>
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

#include "client/md_event.h"
#include "client/sequencer.h"
#include "client/sim_exchange.h"
#include "client/trading_core.h"
#include "common/config.h"
#include "exchange/capture.h"

using namespace ttt;
using namespace ttt::client;

struct BtSink;
using Core = TradingCore<BtSink>;

struct BtSink {
    SimExchange<Core>* ex = nullptr;
    uint64_t now = 0;
    uint64_t hash = 1469598103934665603ULL, records = 0;
    std::FILE* decisions = nullptr;
    std::FILE* orderlog = nullptr;
    void mix(uint64_t v) { for (int i = 0; i < 8; ++i) { hash ^= uint8_t(v >> (8 * i)); hash *= 1099511628211ULL; } }
    bool send(const OrderRequest& r) { return ex->submit(r, now); }
    uint64_t tsc() const { return 0; }
    void log(uint16_t ev, uint64_t a0 = 0, uint64_t a1 = 0, uint64_t a2 = 0, uint64_t a3 = 0, uint64_t a4 = 0, uint64_t a5 = 0) {
        switch (ev) {
            case EV_ORDER_NEW: case EV_ORDER_CANCEL: case EV_ORDER_REPLACE: case EV_ACCEPTED: case EV_EXECUTED:
            case EV_CANCELED: case EV_REJECTED: case EV_REPLACED: case EV_RISK_REJECT: case EV_KILL:
                mix(ev); mix(a0); mix(a1); mix(a2); mix(a3); mix(a4); mix(a5); ++records;
                if (orderlog) std::fprintf(orderlog, "%" PRIu64 " ev=%u %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 "\n",
                                           now, ev, a0, a1, a2, a3, a4, a5);
                break;
            default: break;
        }
    }
    void decision(uint64_t seq, uint16_t loc, const Desired& d) {
        if (decisions) std::fprintf(decisions, "DECISION seq=%" PRIu64 " loc=%u bid=%u bq=%u ask=%u aq=%u\n", seq, loc, d.bid_px, d.bid_qty, d.ask_px, d.ask_qty);
    }
    void request_resync() { ++resyncs; }
    uint64_t resyncs = 0;
};

struct BtEnv {
    Core* core = nullptr;
    SimExchange<Core>* ex = nullptr;
    BtSink* sink = nullptr;
    bool snap_pending = false;
    uint64_t requests = 0;
    void push(MdEvent& ev, uint64_t now) { ex->on_md(ev, now); core->on_md(ev, now, 0); core->flush_updates(now); }
    void deliver(uint64_t seq, const uint8_t* m, uint16_t len, uint64_t now) {
        MdEvent ev; if (!decode_md(m, len, ev)) return;
        ev.seq = seq; ev.from_snapshot = 0;
        push(ev, now);
    }
    void snapshot_msg(const uint8_t*, uint16_t) {}
    void reset_books() { MdEvent ev{}; ev.kind = MdKind::Reset; push(ev, sink->now); }
    void send_request(const mold::Session&, uint64_t, uint16_t) { ++requests; }
    void start_snapshot() { snap_pending = true; }
    void state_changed(FeedState s, bool stale) {
        MdEvent ev{}; ev.kind = MdKind::State; ev.shares = uint32_t(s); ev.price = stale ? 1 : 0; push(ev, sink->now);
    }
    void recovered(uint64_t) {}
};

static CoreConfig core_config(const Config& cfg) {
    CoreConfig c;
    c.name = cfg.get_str("client_name", "SIM");
    c.trade_symbols = cfg.get_list("client_trade_symbols", "ALPHA,BRAVO,CHRLY,DELTA");
    c.strat.alpha = cfg.get_double("strat_alpha", 0.5);
    c.strat.kappa_ticks_per_share = cfg.get_double("strat_kappa_ticks", 0.002);
    c.strat.half_width_ticks = cfg.get_double("strat_half_width_ticks", 2);
    c.strat.base_size = uint32_t(cfg.get_int("strat_base_size", 100));
    c.strat.max_spread_ticks = uint32_t(cfg.get_int("strat_max_spread_ticks", 12));
    c.strat.max_position = cfg.get_int("risk_max_position", 2000);
    c.min_quote_life_ns = uint64_t(cfg.get_int("strat_min_quote_life_us", 1000)) * 1000ULL;
    c.requote_ticks = uint32_t(cfg.get_int("strat_requote_ticks", 1));
    c.pull_grace_ns = uint64_t(cfg.get_int("pull_grace_ms", 5)) * 1000000ULL;
    c.unpull_cooldown_ns = uint64_t(cfg.get_int("unpull_cooldown_ms", 500)) * 1000000ULL;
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
    c.fees.maker_per_share = int64_t(cfg.get_double("fee_maker_per_share", -0.002) * 10000.0 - 0.5);
    c.fees.taker_per_share = int64_t(cfg.get_double("fee_taker_per_share", 0.003) * 10000.0 + 0.5);
    c.eod_path = cfg.get_str("backtest_eod", "");
    c.token_base = 1;
    return c;
}

int main(int argc, char** argv) {
    std::vector<std::string> rest;
    Config cfg = config_from_args(argc, argv, &rest);
    std::string cap, dec_path, olog_path;
    for (size_t i = 0; i + 1 < rest.size(); ++i) {
        if (rest[i] == "--cap") cap = rest[++i];
        else if (rest[i] == "--decisions") dec_path = rest[++i];
        else if (rest[i] == "--orderlog") olog_path = rest[++i];
    }
    if (cap.empty()) { std::fprintf(stderr, "usage: backtest --config demo.conf --cap day.cap [--decisions f] [--orderlog f]\n"); return 2; }

    auto sink = std::make_unique<BtSink>();
    CoreConfig cc = core_config(cfg);
    auto core = std::make_unique<Core>(cc, *sink, nullptr);
    auto ex = std::make_unique<SimExchange<Core>>(uint64_t(cfg.get_int("sim_latency_us", 30)) * 1000ULL, cc.max_symbols);
    ex->attach(core.get());
    sink->ex = ex.get();
    if (!dec_path.empty()) sink->decisions = std::fopen(dec_path.c_str(), "w");
    if (!olog_path.empty()) sink->orderlog = std::fopen(olog_path.c_str(), "w");
    BtEnv env{core.get(), ex.get(), sink.get()};
    SeqConfig sc;
    sc.stale_ns = uint64_t(cfg.get_int("stale_ms", 600)) * 1000000ULL;
    auto seq = std::make_unique<Sequencer<BtEnv>>(env, sc);

    CaptureReader r;
    if (!r.open(cap)) { std::fprintf(stderr, "cannot open %s\n", cap.c_str()); return 1; }
    std::vector<uint8_t> pkt;
    uint64_t ns = 0, packets = 0, last_timer = 0, first_seq = 0;
    bool started = false;
    while (r.next(ns, pkt)) {
        // Capture timestamps are CLOCK_REALTIME, which can step backwards (NTP/WSL host sync):
        // clamp to monotonic or `ns - last_timer` underflows and the timer loop never ends.
        if (started && ns < sink->now) ns = sink->now;
        if (!started) {
            started = true; sink->now = ns; core->start(ns); last_timer = ns;
            ExecEvent up{}; up.kind = ExecKind::GwUp; core->on_exec(up, ns);
        }
        // timers at 1 ms resolution of simulated time
        while (ns - last_timer >= 1000000) { last_timer += 1000000; sink->now = last_timer; ex->advance(last_timer); core->on_timer(last_timer); }
        sink->now = ns;
        ex->advance(ns);
        mold::PacketView v;
        if (v.parse(pkt.data(), pkt.size()) && !first_seq && v.count && !v.is_end_of_session()) first_seq = v.seq;
        seq->on_packet(pkt.data(), pkt.size(), ns);
        if (env.snap_pending) {  // a capture that starts at seq 1 is its own "snapshot": an empty book
            env.snap_pending = false;
            MdEvent sd{}; sd.kind = MdKind::SnapshotDone; core->on_md(sd, ns, 0);
            seq->on_snapshot_end(first_seq ? first_seq : 1, ns);
        }
        ++packets;
    }
    for (int i = 0; i < 1000; ++i) { last_timer += 1000000; sink->now = last_timer; ex->advance(last_timer); core->on_timer(last_timer); }
    core->write_eod();
    if (sink->decisions) std::fclose(sink->decisions);
    if (sink->orderlog) std::fclose(sink->orderlog);

    auto& st = seq->stats();
    std::printf("backtest: packets %" PRIu64 " msgs %" PRIu64 " gaps %" PRIu64 " | orders %" PRIu64 " fills %" PRIu64 " (maker %" PRIu64
                ", taker %" PRIu64 ") pnl $%.2f | risk rejects %" PRIu64 " | records %" PRIu64 "\n",
                packets, st.msgs_applied, st.gaps, core->orders_sent(), ex->fills(), ex->maker_fills(), ex->taker_fills(),
                double(core->total_pnl()) / 10000.0, core->risk().total_rejects(), sink->records);
    for (uint16_t l = 1; l <= cc.max_symbols; ++l)
        if (!core->name_of(l).empty() && core->positions().position(l))
            std::printf("  pos %s %" PRId64 "\n", core->name_of(l).c_str(), core->positions().position(l));
    std::printf("order_log_hash %016" PRIx64 "\n", sink->hash);
    return 0;
}
