// capcompare: compares the ITCH message streams of two capture files message-by-message by
// sequence number (packet boundaries may differ). Used for the byte-identical journal replay
// test (Step 9.1).   capcompare live.cap replay.cap
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "exchange/capture.h"
#include "protocol/moldudp64.h"

using namespace ttt;

static bool load(const char* path, std::vector<std::vector<uint8_t>>& msgs, std::string& session) {
    CaptureReader r;
    if (!r.open(path)) { std::fprintf(stderr, "cannot open %s\n", path); return false; }
    std::vector<uint8_t> pkt; uint64_t ns;
    while (r.next(ns, pkt)) {
        mold::PacketView v;
        if (!v.parse(pkt.data(), pkt.size()) || v.is_heartbeat() || v.is_end_of_session()) continue;
        if (session.empty()) session = v.session.str();
        v.for_each([&](uint64_t seq, const uint8_t* m, uint16_t l) {
            if (seq >= msgs.size()) msgs.resize(seq + 1);
            if (msgs[seq].empty()) msgs[seq].assign(m, m + l);
        });
    }
    return true;
}

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: capcompare a.cap b.cap\n"); return 2; }
    std::vector<std::vector<uint8_t>> a, b; std::string sa, sb;
    if (!load(argv[1], a, sa) || !load(argv[2], b, sb)) return 2;
    uint64_t both = 0, same = 0, diff = 0, only_a = 0, only_b = 0, first_diff = 0;
    size_t n = std::max(a.size(), b.size());
    for (size_t s = 1; s < n; ++s) {
        bool ha = s < a.size() && !a[s].empty(), hb = s < b.size() && !b[s].empty();
        if (ha && hb) { ++both; if (a[s] == b[s]) ++same; else { ++diff; if (!first_diff) first_diff = s; } }
        else if (ha) ++only_a; else if (hb) ++only_b;
    }
    std::printf("session a=%s b=%s\nmessages in both %" PRIu64 ", identical %" PRIu64 ", different %" PRIu64 ", only in a %" PRIu64
                ", only in b %" PRIu64 "\n", sa.c_str(), sb.c_str(), both, same, diff, only_a, only_b);
    if (diff) std::printf("first difference at seq %" PRIu64 "\n", first_diff);
    bool ok = both > 0 && diff == 0 && sa == sb;
    std::printf("%s\n", ok ? "BYTE-IDENTICAL" : "MISMATCH");
    return ok ? 0 : 1;
}
