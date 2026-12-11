// replayer: re-publishes a capture file onto any feed address at 1x (recorded gaps), Nx, or max
// speed (Step 4.4). Optionally rewrites nothing - packets go out byte for byte.
//   replayer --cap day.cap --feed 239.192.1.2:30002 [--speed 1|N|max] [--iface 127.0.0.1] [--loop 0]
#include <signal.h>
#include <immintrin.h>

#include <atomic>
#include <cinttypes>
#include <cstdio>
#include <string>
#include <vector>

#include "common/clock.h"
#include "exchange/capture.h"
#include "net/net.h"

using namespace ttt;
static std::atomic<bool> g_stop{false};
static void on_sig(int) { g_stop = true; }

int main(int argc, char** argv) {
    std::string cap, feed = "239.192.1.2:30002", iface = "127.0.0.1", speed = "1";
    int loops = 1;
    for (int i = 1; i + 1 < argc; i += 2) {
        std::string k = argv[i], v = argv[i + 1];
        if (k == "--cap") cap = v; else if (k == "--feed") feed = v; else if (k == "--iface") iface = v;
        else if (k == "--speed") speed = v; else if (k == "--loop") loops = std::stoi(v);
    }
    signal(SIGINT, on_sig); signal(SIGTERM, on_sig);
    net::FeedSender tx; tx.init({feed}, iface);
    double mult = speed == "max" ? 0.0 : std::stod(speed);
    uint64_t sent = 0, t_start = mono_ns();
    for (int l = 0; l < loops && !g_stop; ++l) {
        CaptureReader r;
        if (!r.open(cap)) { std::fprintf(stderr, "cannot open %s\n", cap.c_str()); return 1; }
        std::vector<uint8_t> pkt; uint64_t ns, first = 0, base = mono_ns();
        while (!g_stop && r.next(ns, pkt)) {
            if (!first) first = ns;
            if (mult > 0) {
                uint64_t due = base + uint64_t(double(ns - first) / mult);
                while (mono_ns() < due) _mm_pause();
            }
            while (tx.send({pkt.data(), pkt.size()}) != 0) _mm_pause();  // EAGAIN: retry (never drop at source)
            ++sent;
        }
    }
    double secs = double(mono_ns() - t_start) / 1e9;
    std::printf("replayer: %" PRIu64 " packets in %.2fs (%.0f pkt/s)\n", sent, secs, double(sent) / secs);
    return 0;
}
