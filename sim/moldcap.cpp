// moldcap: joins a feed and writes every packet with a capture timestamp (Step 4.4).
// It also acts as the "test receiver" of Step 3.5: it checks that every sequence number is
// seen exactly once and reports gaps/duplicates (and, with --gaps-out, lists every gap).
//   moldcap --feed 239.192.1.1:30001 [--iface 127.0.0.1] [--out day.cap] [--seconds N] [--gaps-out f]
#include <signal.h>
#include <sys/socket.h>

#include <atomic>
#include <cinttypes>
#include <cstdio>
#include <string>
#include <vector>

#include "common/clock.h"
#include "exchange/capture.h"
#include "net/net.h"
#include "protocol/moldudp64.h"

using namespace ttt;
static std::atomic<bool> g_stop{false};
static void on_sig(int) { g_stop = true; }

int main(int argc, char** argv) {
    std::string feed = "239.192.1.1:30001", iface = "127.0.0.1", out, gaps_out;
    double seconds = 0;
    for (int i = 1; i + 1 < argc; i += 2) {
        std::string k = argv[i], v = argv[i + 1];
        if (k == "--feed") feed = v; else if (k == "--iface") iface = v; else if (k == "--out") out = v;
        else if (k == "--seconds") seconds = std::stod(v); else if (k == "--gaps-out") gaps_out = v;
    }
    signal(SIGINT, on_sig); signal(SIGTERM, on_sig);
    int fd = net::udp_feed_receiver(net::Addr::parse(feed), iface, 32 << 20, false);
    CaptureWriter cap;
    if (!out.empty() && !cap.open(out)) { std::fprintf(stderr, "cannot open %s\n", out.c_str()); return 1; }
    std::FILE* gf = gaps_out.empty() ? nullptr : std::fopen(gaps_out.c_str(), "w");

    uint64_t start = mono_ns(), eos_at = 0;
    uint64_t packets = 0, msgs = 0, hbs = 0, dup_msgs = 0, gaps = 0, gap_msgs = 0, bad = 0;
    uint64_t expected = 0;  // next expected message seq (0 = not started)
    mold::Session sess{}; bool have_sess = false;
    std::vector<uint8_t> seen;  // bitmap of message seqs seen (for exact duplicate / late-arrival accounting)
    auto mark = [&](uint64_t s) -> bool {
        if (s >= seen.size() * 8) seen.resize(std::max<size_t>(seen.size() * 2, (s / 8) + 1024), 0);
        bool was = seen[s / 8] & (1u << (s % 8));
        seen[s / 8] |= uint8_t(1u << (s % 8));
        return was;
    };
    uint8_t buf[2048];
    while (!g_stop) {
        if (seconds > 0 && double(mono_ns() - start) / 1e9 >= seconds) break;
        if (eos_at && mono_ns() - eos_at > 1500000000ULL) break;
        ssize_t n = recv(fd, buf, sizeof buf, 0);
        if (n < 0) { usleep(50); continue; }
        uint64_t t = realtime_ns();
        if (cap.packets() == 0 && out.size()) {}
        cap.write(t, buf, uint16_t(n));
        ++packets;
        mold::PacketView v;
        if (!v.parse(buf, size_t(n)) || !v.valid()) { ++bad; continue; }
        if (!have_sess) { sess = v.session; have_sess = true; }
        if (!(v.session == sess)) { std::fprintf(stderr, "session changed %s -> %s\n", sess.str().c_str(), v.session.str().c_str()); sess = v.session; expected = 0; seen.clear(); }
        if (v.is_end_of_session()) { if (!eos_at) eos_at = mono_ns(); }
        uint64_t first = v.seq;
        uint64_t cnt = (v.is_heartbeat() || v.is_end_of_session()) ? 0 : v.count;
        if (cnt == 0) { ++hbs; }
        if (expected == 0) expected = first;  // start wherever we joined
        if (first > expected) {
            ++gaps; gap_msgs += first - expected;
            if (gf) std::fprintf(gf, "%" PRIu64 " %" PRIu64 "\n", expected, first - expected);
        }
        for (uint64_t s = first; s < first + cnt; ++s) { if (mark(s)) ++dup_msgs; else ++msgs; }
        if (first + cnt > expected) expected = first + cnt;
    }
    cap.close();
    if (gf) std::fclose(gf);
    std::printf("moldcap: packets %" PRIu64 " msgs %" PRIu64 " heartbeats %" PRIu64 " gaps %" PRIu64 " gap_msgs %" PRIu64
                " dup_msgs %" PRIu64 " bad %" PRIu64 " last_expected %" PRIu64 " session %s\n",
                packets, msgs, hbs, gaps, gap_msgs, dup_msgs, bad, expected, sess.str().c_str());
    return 0;
}
