// itchdump: prints the MoldUDP64 packets and ITCH messages of a capture file.
//   itchdump day.cap [--summary] [--limit N]
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "client/book_builder.h"
#include "exchange/capture.h"
#include "protocol/itch.h"
#include "protocol/moldudp64.h"

using namespace ttt;

struct Printer {
    bool print = true;
    void on(const itch::SystemEvent& m) { if (print) std::printf("  S ts=%" PRIu64 " event=%c\n", m.ts, m.event_code); }
    void on(const itch::StockDirectory& m) { if (print) std::printf("  R loc=%u stock=%s lot=%u\n", m.locate, m.stock.str().c_str(), m.round_lot); }
    void on(const itch::AddOrder& m) {
        if (print) std::printf("  A loc=%u ref=%" PRIu64 " %c %u %s @ %s\n", m.locate, m.ref, m.side, m.shares, m.stock.str().c_str(), itch::price_str(m.price).c_str());
    }
    void on(const itch::OrderExecuted& m) { if (print) std::printf("  E loc=%u ref=%" PRIu64 " shares=%u match=%" PRIu64 "\n", m.locate, m.ref, m.shares, m.match); }
    void on(const itch::OrderCancel& m) { if (print) std::printf("  X loc=%u ref=%" PRIu64 " shares=%u\n", m.locate, m.ref, m.shares); }
    void on(const itch::OrderDelete& m) { if (print) std::printf("  D loc=%u ref=%" PRIu64 "\n", m.locate, m.ref); }
    void on(const itch::OrderReplace& m) {
        if (print) std::printf("  U loc=%u ref=%" PRIu64 " -> %" PRIu64 " %u @ %s\n", m.locate, m.orig_ref, m.new_ref, m.shares, itch::price_str(m.price).c_str());
    }
};

int main(int argc, char** argv) {
    if (argc < 2) { std::fprintf(stderr, "usage: itchdump <file.cap> [--summary] [--limit N]\n"); return 2; }
    bool summary = false, market = false; uint64_t limit = UINT64_MAX;
    for (int i = 2; i < argc; ++i) {
        if (!std::strcmp(argv[i], "--summary")) summary = true;
        else if (!std::strcmp(argv[i], "--limit") && i + 1 < argc) limit = std::stoull(argv[++i]);
        else if (!std::strcmp(argv[i], "--market")) { market = true; summary = true; }
    }
    CaptureReader r;
    if (!r.open(argv[1])) { std::fprintf(stderr, "cannot open %s\n", argv[1]); return 1; }
    std::vector<uint8_t> pkt; uint64_t ns, packets = 0, msgs = 0, hb = 0, eos = 0, first_ns = 0, last_ns = 0;
    std::map<char, uint64_t> by_type;
    Printer pr; pr.print = !summary;
    // --market: Stage 4 market-quality check. After every book message, for the touched symbol:
    // are both sides present, and what is the spread in ticks?
    auto bb = std::make_unique<client::BookBuilder>(64, 1 << 20, 4096);
    struct Apply {
        client::BookBuilder* b; uint16_t last = 0;
        void on(const itch::AddOrder& m) { b->add(m.locate, m.ref, m.side, m.price, m.shares); last = m.locate; }
        void on(const itch::OrderExecuted& m) { b->reduce(m.ref, m.shares); last = m.locate; }
        void on(const itch::OrderCancel& m) { b->reduce(m.ref, m.shares); last = m.locate; }
        void on(const itch::OrderDelete& m) { b->del(m.ref); last = m.locate; }
        void on(const itch::OrderReplace& m) { b->replace(m.orig_ref, m.new_ref, m.shares, m.price); last = m.locate; }
    } ap{bb.get()};
    uint64_t samples = 0, both = 0, spread_hist[12] = {};
    while (r.next(ns, pkt) && packets < limit) {
        if (!first_ns) first_ns = ns;
        last_ns = ns;
        ++packets;
        mold::PacketView v;
        if (!v.parse(pkt.data(), pkt.size())) continue;
        if (v.is_heartbeat()) { ++hb; if (!summary) std::printf("HB session=%s next=%" PRIu64 "\n", v.session.str().c_str(), v.seq); continue; }
        if (v.is_end_of_session()) { ++eos; if (!summary) std::printf("EOS next=%" PRIu64 "\n", v.seq); continue; }
        if (!summary) std::printf("PKT ns=%" PRIu64 " session=%s seq=%" PRIu64 " count=%u\n", ns, v.session.str().c_str(), v.seq, v.count);
        v.for_each([&](uint64_t, const uint8_t* p, uint16_t l) {
            ++msgs; ++by_type[char(p[0])]; itch::decode(p, l, pr);
            if (!market) return;
            ap.last = 0; itch::decode(p, l, ap);
            if (!ap.last || msgs < 1000) return;  // skip the opening seconds while books build up
            client::Top t = bb->top(ap.last); ++samples;
            if (t.bid && t.ask) { ++both; uint64_t s = (t.ask - t.bid) / 100; ++spread_hist[s < 11 ? s : 11]; }
        });
    }
    double secs = double(last_ns - first_ns) / 1e9;
    std::printf("packets %" PRIu64 " msgs %" PRIu64 " heartbeats %" PRIu64 " eos %" PRIu64 " span %.2fs rate %.0f msg/s\n", packets,
                msgs, hb, eos, secs, secs > 0 ? double(msgs) / secs : 0.0);
    for (auto& [t, c] : by_type) std::printf("  %c: %" PRIu64 "\n", t, c);
    if (market && samples) {
        std::printf("market quality: both sides present %.2f%% of %" PRIu64 " book updates\n", 100.0 * double(both) / double(samples), samples);
        uint64_t one_to_five = 0;
        for (int s = 1; s <= 5; ++s) one_to_five += spread_hist[s];
        std::printf("spread 1-5 ticks: %.1f%% of two-sided updates; distribution (ticks:%%):", 100.0 * double(one_to_five) / double(both ? both : 1));
        for (int s = 0; s < 12; ++s)
            if (spread_hist[s]) std::printf(" %d%s:%.1f", s, s == 11 ? "+" : "", 100.0 * double(spread_hist[s]) / double(both));
        std::printf("\n");
    }
    return 0;
}
