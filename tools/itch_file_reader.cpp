// itch_file_reader: the realism proof (Step 10.5). Feeds a REAL Nasdaq TotalView-ITCH 5.0
// historical file (each message preceded by a 2-byte big-endian length) through the same
// decoder and order-level book builder the trading client uses. Message types we don't
// implement are skipped via the decoder's unknown-type path and counted.
//   zcat 01302019.NASDAQ_ITCH50.gz | itch_file_reader - [--symbol AAPL] [--at 10:00:00] [--max-msgs N]
//   itch_file_reader file.bin ...
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "client/book_builder.h"
#include "common/clock.h"
#include "common/endian.h"
#include "protocol/itch.h"

using namespace ttt;
using namespace ttt::client;

struct Reader {
    BookBuilder* bb;
    std::vector<std::string> names = std::vector<std::string>(65536);
    uint64_t by_type[256] = {}, unknown_type = 0, unknown_ref = 0, symbols = 0, peak_resting = 0, applied = 0;
    void on(const itch::StockDirectory& m) { names[m.locate] = m.stock.str(); ++symbols; }
    void on(const itch::AddOrder& m) { apply(bb->add(m.locate, m.ref, m.side, m.price, m.shares)); peak(); }   // A and F
    void on(const itch::OrderExecuted& m) { apply(bb->reduce(m.ref, m.shares)); }                         // E and C
    void on(const itch::OrderCancel& m) { apply(bb->reduce(m.ref, m.shares)); }
    void on(const itch::OrderDelete& m) { apply(bb->del(m.ref)); }
    void on(const itch::OrderReplace& m) { apply(bb->replace(m.orig_ref, m.new_ref, m.shares, m.price)); peak(); }
    void on_unknown(const uint8_t*, size_t) { ++unknown_type; }
    void apply(Apply a) { if (a == Apply::UnknownRef) ++unknown_ref; else if (a == Apply::Ok) ++applied; }
    void peak() { if (bb->resting_orders() > peak_resting) peak_resting = bb->resting_orders(); }
};

static uint64_t parse_hms(const std::string& s) {
    int h = 0, m = 0, sec = 0; std::sscanf(s.c_str(), "%d:%d:%d", &h, &m, &sec);
    return (uint64_t(h) * 3600 + uint64_t(m) * 60 + uint64_t(sec)) * 1000000000ULL;
}

int main(int argc, char** argv) {
    if (argc < 2) { std::fprintf(stderr, "usage: itch_file_reader <file|-> [--symbol AAPL] [--at 10:00:00] [--max-msgs N]\n"); return 2; }
    std::string path = argv[1], symbol = "AAPL", at = "10:00:00";
    uint64_t max_msgs = UINT64_MAX;
    for (int i = 2; i + 1 < argc; i += 2) {
        if (!std::strcmp(argv[i], "--symbol")) symbol = argv[i + 1];
        else if (!std::strcmp(argv[i], "--at")) at = argv[i + 1];
        else if (!std::strcmp(argv[i], "--max-msgs")) max_msgs = std::stoull(argv[i + 1]);
    }
    std::FILE* f = path == "-" ? stdin : std::fopen(path.c_str(), "rb");
    if (!f) { std::fprintf(stderr, "cannot open %s\n", path.c_str()); return 1; }
    static char iobuf[1 << 22];
    std::setvbuf(f, iobuf, _IOFBF, sizeof iobuf);
    // Real files have ~9k symbols and millions of resting orders: size accordingly (start-up only).
    auto bb = std::make_unique<BookBuilder>(16384, 1u << 24, 16);
    Reader rd{bb.get()};
    uint64_t snap_ts = parse_hms(at), msgs = 0, bytes = 0;
    bool snapped = false;
    std::string snapshot_text;
    uint8_t buf[65536];
    uint64_t t0 = mono_ns(), first_ts = 0, last_ts = 0, decode_ns = 0;
    while (msgs < max_msgs) {
        uint8_t lb[2];
        if (std::fread(lb, 1, 2, f) != 2) break;
        uint16_t len = load_be16(lb);
        if (len == 0 || std::fread(buf, 1, len, f) != len) break;
        ++msgs; bytes += len + 2u;
        ++rd.by_type[buf[0]];
        if (len >= 11) {
            uint64_t ts = load_be48(buf + 5);
            if (!first_ts) first_ts = ts;
            last_ts = ts;
            if (!snapped && ts >= snap_ts) {  // top-of-book snapshot of one symbol at the chosen time
                snapped = true;
                for (uint16_t l = 1; l < 16384; ++l) {
                    if (rd.names[l] != symbol) continue;
                    const SymbolBook& b = bb->book(l);
                    char line[160];
                    snapshot_text += "top of book " + symbol + " at " + at + " (locate " + std::to_string(l) + "):\n";
                    for (int k = 4; k >= 0; --k) if (auto* p = b.asks.level(size_t(k))) {
                        std::snprintf(line, sizeof line, "  ASK %10s %8" PRIu64 " (%u orders)\n", itch::price_str(p->price).c_str(), p->shares, p->count);
                        snapshot_text += line;
                    }
                    for (int k = 0; k < 5; ++k) if (auto* p = b.bids.level(size_t(k))) {
                        std::snprintf(line, sizeof line, "  BID %10s %8" PRIu64 " (%u orders)\n", itch::price_str(p->price).c_str(), p->shares, p->count);
                        snapshot_text += line;
                    }
                }
            }
        }
        uint64_t a = rdtsc();
        itch::decode(buf, len, rd);
        decode_ns += rdtsc() - a;
    }
    double secs = double(mono_ns() - t0) / 1e9;
    TscClock clk; clk.calibrate(50);
    double proc_secs = double(clk.ticks_to_ns(decode_ns)) / 1e9;
    std::printf("messages        %" PRIu64 " (%.1f MB) in %.2fs wall incl. I/O = %.2f M msg/s\n", msgs, double(bytes) / 1e6, secs, double(msgs) / secs / 1e6);
    std::printf("decode+book     %.2fs = %.2f M msg/s (excluding file I/O / gunzip)\n", proc_secs, double(msgs) / proc_secs / 1e6);
    std::printf("market time     %02d:%02d -> %02d:%02d (first/last message timestamp)\n", int(first_ts / 3600000000000ULL),
                int(first_ts / 60000000000ULL % 60), int(last_ts / 3600000000000ULL), int(last_ts / 60000000000ULL % 60));
    std::printf("symbols         %" PRIu64 " (stock directory messages)\n", rd.symbols);
    std::printf("peak resting    %" PRIu64 " orders; resting at end %" PRIu64 "\n", rd.peak_resting, bb->resting_orders());
    std::printf("book msgs       applied %" PRIu64 ", unknown refs %" PRIu64 "\n", rd.applied, rd.unknown_ref);
    std::printf("skipped types   %" PRIu64 " messages of types we don't implement\n", rd.unknown_type);
    std::printf("by type        ");
    for (int t = 0; t < 256; ++t) if (rd.by_type[t]) std::printf(" %c:%" PRIu64, char(t), rd.by_type[t]);
    std::printf("\n%s", snapshot_text.empty() ? ("(no snapshot: file ends before " + at + " or symbol " + symbol + " not found)\n").c_str() : snapshot_text.c_str());
    return 0;
}
