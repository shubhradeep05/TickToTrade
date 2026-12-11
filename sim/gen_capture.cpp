// gen_capture: a DETERMINISTIC synthetic trading day. Runs the real MatchingEngine in-process
// with seeded order flow around a random-walk fair value (no network, no threads), packetises
// the ITCH output into MoldUDP64 and writes a capture file with synthetic timestamps.
// Same seed + same code => byte-identical file. Used for the golden test (Step 9.3) and for
// repeatable benchmarks.
//   gen_capture --out golden.cap [--seed 42] [--seconds 30] [--rate 5000]
#include <cinttypes>
#include <cmath>
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

#include "common/rng.h"
#include "exchange/capture.h"
#include "exchange/matching_engine.h"
#include "protocol/moldudp64.h"

using namespace ttt;

struct GenSink {
    mold::PacketBuilder pb;
    CaptureWriter cap;
    uint64_t now = 0, msgs = 0;
    template <class M> void pub(const M& m) {
        uint8_t b[64]; size_t n = itch::encode(m, b);
        if (!pb.try_append(b, uint16_t(n))) { flush(); pb.try_append(b, uint16_t(n)); }
        ++msgs;
    }
    template <class M> void priv(uint32_t, const M&) {}
    void flush() { if (!pb.empty()) { auto p = pb.finish(); cap.write(now, p.data(), uint16_t(p.size())); } }
};

int main(int argc, char** argv) {
    std::string out = "golden.cap";
    uint64_t seed = 42; double seconds = 30, rate = 5000;
    for (int i = 1; i + 1 < argc; i += 2) {
        std::string k = argv[i], v = argv[i + 1];
        if (k == "--out") out = v; else if (k == "--seed") seed = std::stoull(v);
        else if (k == "--seconds") seconds = std::stod(v); else if (k == "--rate") rate = std::stod(v);
    }
    auto sink = std::make_unique<GenSink>();
    if (!sink->cap.open(out)) { std::fprintf(stderr, "cannot open %s\n", out.c_str()); return 1; }
    sink->pb.reset(mold::Session::from("GOLDEN0001"), 1);
    const char* names[] = {"ALPHA", "BRAVO", "CHRLY", "DELTA", "ECHOO", "FXTRT", "GOLFF", "HOTEL"};
    double px0[] = {150.00, 42.10, 310.55, 77.00, 12.34, 220.00, 95.50, 501.25};
    std::vector<exch::SymbolInfo> syms;
    for (int i = 0; i < 8; ++i) syms.push_back({itch::Stock::from(names[i]), uint32_t(px0[i] * 10000 + 0.5), 100});
    exch::MatchingEngine<GenSink> eng(syms, {}, *sink);
    const int kSess = 20;
    for (int i = 0; i < kSess; ++i) eng.add_session("G" + std::to_string(i));
    Rng rng(seed);
    uint64_t t = 9ULL * 3600 * 1000000000ULL + 30ULL * 60 * 1000000000ULL;  // 09:30:00
    sink->now = t;
    eng.start_of_day(t);
    sink->flush();
    std::vector<double> fair(8);
    for (int i = 0; i < 8; ++i) fair[i] = px0[i] * 100;  // ticks
    std::vector<std::vector<std::pair<std::string, uint16_t>>> live(kSess);
    uint64_t tok = 0, end = t + uint64_t(seconds * 1e9);
    while (t < end) {
        t += uint64_t(rng.exponential(rate) * 1e9) + 1;
        sink->now = t;
        int li = int(rng.below(8));
        fair[size_t(li)] += rng.normal() * 0.3;
        uint32_t s = uint32_t(rng.below(kSess));
        auto& lv = live[s];
        double u = rng.uniform();
        int64_t f = int64_t(std::llround(fair[size_t(li)]));
        if (u < 0.6 || lv.empty()) {
            char side = rng.chance(0.5) ? 'B' : 'S';
            bool aggressive = rng.chance(0.15);
            int64_t off = aggressive ? -int64_t(rng.below(2)) : 1 + int64_t(rng.below(5));
            int64_t p = side == 'B' ? f - off : f + off;
            ouch::EnterOrder e; e.token = ouch::Token::from("T" + std::to_string(++tok)); e.side = side;
            e.shares = uint32_t(100 * rng.range(1, 5)); e.stock = syms[size_t(li)].stock; e.price = uint32_t(std::max<int64_t>(p, 1) * 100);
            e.tif = aggressive ? ouch::kTifIoc : ouch::kTifDay;
            eng.on_enter(s, e, t);
            if (!aggressive) lv.push_back({e.token.str(), uint16_t(li + 1)});
        } else if (u < 0.9) {
            size_t k = rng.below(lv.size());
            ouch::CancelOrder c; c.token = ouch::Token::from(lv[k].first); c.shares = 0;
            eng.on_cancel(s, c, t);
            lv[k] = lv.back(); lv.pop_back();
        } else {
            size_t k = rng.below(lv.size());
            std::string nt = "T" + std::to_string(++tok);
            ouch::ReplaceOrder r; r.existing = ouch::Token::from(lv[k].first); r.replacement = ouch::Token::from(nt);
            int64_t lf = int64_t(std::llround(fair[lv[k].second - 1]));
            r.shares = uint32_t(100 * rng.range(1, 5)); r.price = uint32_t(std::max<int64_t>(lf + rng.range(-4, 4), 1) * 100);
            eng.on_replace(s, r, t);
            lv[k].first = nt;
        }
        if (lv.size() > 300) lv.erase(lv.begin(), lv.begin() + 150);
        if (rng.chance(0.5)) sink->flush();  // vary packet sizes deterministically
    }
    eng.end_of_day(t);
    sink->flush();
    // a heartbeat and an end-of-session packet, like the real publisher
    auto hb = sink->pb.heartbeat(); sink->cap.write(t + 1000, hb.data(), uint16_t(hb.size()));
    auto eos = sink->pb.end_of_session(); sink->cap.write(t + 2000, eos.data(), uint16_t(eos.size()));
    sink->cap.close();
    std::printf("gen_capture: seed %" PRIu64 " -> %s: %" PRIu64 " messages, %" PRIu64 " fills, next_seq %" PRIu64 "\n", seed,
                out.c_str(), sink->msgs, eng.stats().fills, sink->pb.next_seq());
    for (uint16_t l = 1; l <= 8; ++l) std::printf("hash %s %016" PRIx64 "\n", names[l - 1], eng.book_hash(l));
    return 0;
}
