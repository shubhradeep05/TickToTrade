// Component benchmarks on a recorded/generated capture (Stage 8). Single thread, warm caches,
// median of 5 runs. Prints a markdown table for docs/RESULTS.md.
//   bench_components day.cap
// Measures:
//   * ITCH decode only (msgs/s)
//   * sequencer + decode + order-level book build (the whole feed handler, msgs/s)
//   * book build with std::unordered_map refs vs FlatHashMap refs (OPT-04)
//   * price levels: std::map vs sorted-array ladder (OPT-03)
//   * pre-trade risk check and strategy cost (ns/call)
#include <algorithm>
#include <cinttypes>
#include <cstdio>
#include <functional>
#include <map>
#include <memory>
#include <unordered_map>
#include <vector>

#include "client/book_builder.h"
#include "client/md_event.h"
#include "client/risk.h"
#include "client/sequencer.h"
#include "client/strategy.h"
#include "common/clock.h"
#include "exchange/capture.h"
#include "protocol/itch.h"
#include "protocol/moldudp64.h"

using namespace ttt;
using namespace ttt::client;

static std::vector<std::vector<uint8_t>> g_pkts;
static uint64_t g_msgs = 0;

template <class F>
static double median_rate(F&& f, uint64_t items, int runs = 5) {
    std::vector<double> r;
    for (int i = 0; i < runs; ++i) {
        uint64_t t0 = mono_ns();
        f();
        uint64_t dt = mono_ns() - t0;
        r.push_back(double(items) * 1e9 / double(dt));
    }
    std::sort(r.begin(), r.end());
    return r[r.size() / 2];
}

struct CountDecoder {
    uint64_t n = 0, x = 0;
    template <class M> void on(const M& m) { ++n; x += m.ts; }
};

// Reference book with std::map levels + std::unordered_map refs (the "correct first" version).
struct MapBook {
    struct O { uint16_t loc; char side; uint32_t px, sh; };
    std::unordered_map<uint64_t, O> refs;
    std::vector<std::map<uint32_t, uint64_t, std::greater<>>> bids{64};
    std::vector<std::map<uint32_t, uint64_t>> asks{64};
    void add(uint16_t l, uint64_t r, char s, uint32_t px, uint32_t sh) {
        refs[r] = {l, s, px, sh};
        if (s == 'B') bids[l][px] += sh; else asks[l][px] += sh;
    }
    void reduce(uint64_t r, uint32_t sh) {
        auto it = refs.find(r); if (it == refs.end()) return;
        O& o = it->second; if (sh > o.sh) sh = o.sh;
        if (o.side == 'B') { auto& m = bids[o.loc]; if ((m[o.px] -= sh) == 0) m.erase(o.px); }
        else { auto& m = asks[o.loc]; if ((m[o.px] -= sh) == 0) m.erase(o.px); }
        o.sh -= sh; if (!o.sh) refs.erase(it);
    }
    void del(uint64_t r) { auto it = refs.find(r); if (it != refs.end()) reduce(r, it->second.sh); }
    void replace(uint64_t r, uint64_t nr, uint32_t sh, uint32_t px) {
        auto it = refs.find(r); if (it == refs.end()) return;
        O o = it->second; del(r); add(o.loc, nr, o.side, px, sh);
    }
};

template <class Book>
struct BookApply {
    Book* b;
    void on(const itch::AddOrder& m) { b->add(m.locate, m.ref, m.side, m.price, m.shares); }
    void on(const itch::OrderExecuted& m) { b->reduce(m.ref, m.shares); }
    void on(const itch::OrderCancel& m) { b->reduce(m.ref, m.shares); }
    void on(const itch::OrderDelete& m) { b->del(m.ref); }
    void on(const itch::OrderReplace& m) { b->replace(m.orig_ref, m.new_ref, m.shares, m.price); }
};

struct SeqEnv {
    BookBuilder* bb; uint64_t n = 0;
    void deliver(uint64_t, const uint8_t* m, uint16_t len, uint64_t) {
        MdEvent ev; if (!decode_md(m, len, ev)) return;
        ++n;
        switch (ev.kind) {
            case MdKind::Add: bb->add(ev.locate, ev.ref, ev.side, ev.price, ev.shares); break;
            case MdKind::Exec: case MdKind::Cancel: bb->reduce(ev.ref, ev.shares); break;
            case MdKind::Delete: bb->del(ev.ref); break;
            case MdKind::Replace: bb->replace(ev.ref, ev.new_ref, ev.shares, ev.price); break;
            default: break;
        }
    }
    void snapshot_msg(const uint8_t*, uint16_t) {}
    void reset_books() {}
    void send_request(const mold::Session&, uint64_t, uint16_t) {}
    void start_snapshot() {}
    void state_changed(FeedState, bool) {}
    void recovered(uint64_t) {}
};

int main(int argc, char** argv) {
    if (argc < 2) { std::fprintf(stderr, "usage: bench_components <file.cap>\n"); return 2; }
    CaptureReader r; if (!r.open(argv[1])) { std::fprintf(stderr, "cannot open\n"); return 1; }
    std::vector<uint8_t> p; uint64_t ns;
    while (r.next(ns, p)) {
        g_pkts.push_back(p);
        mold::PacketView v; if (v.parse(p.data(), p.size()) && !v.is_heartbeat() && !v.is_end_of_session()) g_msgs += v.count;
    }
    std::printf("capture %s: %zu packets, %" PRIu64 " messages\n\n", argv[1], g_pkts.size(), g_msgs);
    std::printf("| benchmark | result |\n|---|---:|\n");

    double dec = median_rate([] {
        CountDecoder d;
        for (auto& pk : g_pkts) { mold::PacketView v; v.parse(pk.data(), pk.size()); v.for_each([&](uint64_t, const uint8_t* m, uint16_t l) { itch::decode(m, l, d); }); }
        if (d.x == 42) std::printf("!");
    }, g_msgs);
    std::printf("| ITCH decode only | %.1f M msg/s |\n", dec / 1e6);

    double flat = median_rate([] {
        auto bb = std::make_unique<BookBuilder>(64, 1 << 20, 4096);
        BookApply<BookBuilder> a{bb.get()};
        for (auto& pk : g_pkts) { mold::PacketView v; v.parse(pk.data(), pk.size()); v.for_each([&](uint64_t, const uint8_t* m, uint16_t l) { itch::decode(m, l, a); }); }
    }, g_msgs);
    std::printf("| decode + order-level book (FlatHashMap refs, array ladder) | %.1f M msg/s |\n", flat / 1e6);

    for (uint32_t cap : {1u << 16, 1u << 18}) {
        double v = median_rate([cap] {
            auto bb = std::make_unique<BookBuilder>(64, cap, 4096);
            BookApply<BookBuilder> a{bb.get()};
            for (auto& pk : g_pkts) { mold::PacketView v; v.parse(pk.data(), pk.size()); v.for_each([&](uint64_t, const uint8_t* m, uint16_t l) { itch::decode(m, l, a); }); }
        }, g_msgs);
        std::printf("| decode + order-level book, capacity sized to %u orders | %.1f M msg/s |\n", cap, v / 1e6);
    }
    double mapb = median_rate([] {
        auto mb = std::make_unique<MapBook>();
        BookApply<MapBook> a{mb.get()};
        for (auto& pk : g_pkts) { mold::PacketView v; v.parse(pk.data(), pk.size()); v.for_each([&](uint64_t, const uint8_t* m, uint16_t l) { itch::decode(m, l, a); }); }
    }, g_msgs);
    std::printf("| decode + book (std::unordered_map refs, std::map levels) | %.1f M msg/s |\n", mapb / 1e6);

    double seq = median_rate([] {
        auto bb = std::make_unique<BookBuilder>(64, 1 << 20, 4096);
        SeqEnv env{bb.get()};
        auto s = std::make_unique<Sequencer<SeqEnv>>(env);
        uint64_t t = 1;
        for (auto& pk : g_pkts) {
            s->on_packet(pk.data(), pk.size(), ++t);
            if (s->state() == FeedState::SnapshotLoading) s->on_snapshot_end(1, t);
        }
    }, g_msgs);
    std::printf("| full feed handler: sequencer + decode + MdEvent + book | %.1f M msg/s |\n", seq / 1e6);

    // risk + strategy cost
    PreTradeRisk risk; RiskLimits lim; lim.rate_per_symbol = 1000000000; lim.rate_burst = 1000000000; lim.global_rate = 1000000000;
    risk.init(lim, 8, 0);
    RiskContext c; c.feed_tradable = true; c.symbol_enabled = true; c.mid = 1000000;
    OrderRequest q{}; q.type = ReqType::New; q.side = 'B'; q.shares = 100; q.locate = 1;
    const int N = 2000000;
    uint64_t t0 = mono_ns(); int okc = 0;
    for (int i = 0; i < N; ++i) { q.price = 1000000 - uint32_t(i % 7) * 100; okc += risk.check(q, c, uint64_t(i) * 2000000) == RiskResult::Ok; }
    double risk_ns = double(mono_ns() - t0) / N;
    std::printf("| pre-trade risk check (11 checks, all pass) | %.1f ns/check |\n", risk_ns);
    StratInput in; in.tradable = true; in.top.bid = 1000000; in.top.ask = 1000100; in.top.bid_qty = 500; in.top.ask_qty = 300;
    StratParams sp; double acc = 0;
    t0 = mono_ns();
    for (int i = 0; i < N; ++i) { in.position = i % 500; in.top.bid_qty = 100 + uint64_t(i % 900); acc += compute_quotes(in, sp).fair; }
    std::printf("| strategy (signal + desired quotes) | %.1f ns/call |\n", double(mono_ns() - t0) / N);
    if (acc == 42 || okc == 42) std::printf("!");
    return 0;
}
