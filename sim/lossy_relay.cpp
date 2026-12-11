// Lossy relay / fault injector (Step 3.5, DD-23). Joins feed A, applies faults, re-sends to
// feed B. Faults are changed live via the control port (text):
//   drop p | burst p len | reorder p maxdelay_packets | dup p | delay_us d jitter_us |
//   blackout ms | clear | status
// burst: each packet starts a run of `len` drops with probability p; p >= 1 means one-shot.
// Every dropped data packet is logged as "seq count" so tests can check exact recovery.
#include <signal.h>
#include <sys/socket.h>

#include <atomic>
#include <cinttypes>
#include <cstdio>
#include <deque>
#include <sstream>
#include <string>
#include <vector>

#include "common/clock.h"
#include "common/config.h"
#include "common/rng.h"
#include "net/net.h"
#include "protocol/moldudp64.h"

using namespace ttt;
static std::atomic<bool> g_stop{false};
static void on_sig(int) { g_stop = true; }

struct Held { uint64_t release_ns; int64_t after_packets; std::vector<uint8_t> data; };

int main(int argc, char** argv) {
    signal(SIGINT, on_sig); signal(SIGTERM, on_sig); signal(SIGPIPE, SIG_IGN);
    Config cfg = config_from_args(argc, argv);
    std::string prefix = cfg.get_str("relay_prefix", "relay");
    std::string in = cfg.get_str(prefix + "_in", "239.192.1.1:30001");
    std::string out = cfg.get_str(prefix + "_out", "239.192.1.2:30002");
    std::string ctl = cfg.get_str(prefix + "_control", "127.0.0.1:30901");
    std::string iface = cfg.get_str("md_iface", "127.0.0.1");
    std::string droplog = cfg.get_str(prefix + "_drop_log", "run/relay_drops.txt");
    Rng rng(uint64_t(cfg.get_int(prefix + "_seed", 7)));
    double drop_p = cfg.get_double(prefix + "_drop", 0.0), burst_p = 0, reorder_p = 0, dup_p = 0;
    int burst_len = 0, reorder_max = 0, burst_left = 0;
    uint64_t delay_ns = 0, jitter_ns = 0, blackout_until = 0;

    int rfd = net::udp_feed_receiver(net::Addr::parse(in), iface, 32 << 20, false);
    net::FeedSender tx; tx.init({out}, iface);
    auto ca = net::Addr::parse(ctl);
    int cfd = net::udp_bind(ca.ip(), ca.port());
    std::FILE* dl = std::fopen(droplog.c_str(), "w");
    std::fprintf(stderr, "relay: %s -> %s control %s drop %.4f\n", in.c_str(), out.c_str(), ctl.c_str(), drop_p);

    uint64_t rx = 0, sent = 0, dropped = 0, dropped_msgs = 0, dups = 0, reordered = 0, delayed = 0;
    std::deque<Held> held;
    auto send = [&](const uint8_t* p, size_t n) { tx.send({p, n}); ++sent; };
    auto log_drop = [&](const uint8_t* p, size_t n) {
        ++dropped;
        mold::PacketView v;
        if (dl && v.parse(p, n)) {
            if (v.is_heartbeat()) std::fprintf(dl, "hb %" PRIu64 "\n", v.seq);
            else if (v.is_end_of_session()) std::fprintf(dl, "eos %" PRIu64 "\n", v.seq);
            else { std::fprintf(dl, "%" PRIu64 " %u\n", v.seq, v.count); dropped_msgs += v.count; }
            std::fflush(dl);
        }
    };

    uint8_t buf[2048];
    uint64_t last_flush = mono_ns();
    while (!g_stop) {
        bool idle = true;
        // control commands
        while (true) {
            sockaddr_in from{}; socklen_t fl = sizeof from;
            char cb[256]; ssize_t n = recvfrom(cfd, cb, sizeof cb - 1, 0, reinterpret_cast<sockaddr*>(&from), &fl);
            if (n < 0) break;
            cb[n] = 0;
            std::istringstream is(cb); std::string cmd; is >> cmd;
            std::ostringstream rep;
            if (cmd == "drop") { is >> drop_p; rep << "drop " << drop_p; }
            else if (cmd == "burst") { is >> burst_p >> burst_len; rep << "burst " << burst_p << " " << burst_len; }
            else if (cmd == "reorder") { is >> reorder_p >> reorder_max; rep << "reorder " << reorder_p << " " << reorder_max; }
            else if (cmd == "dup") { is >> dup_p; rep << "dup " << dup_p; }
            else if (cmd == "delay_us") { double d = 0, j = 0; is >> d >> j; delay_ns = uint64_t(d * 1000); jitter_ns = uint64_t(j * 1000); rep << "delay_us " << d << " " << j; }
            else if (cmd == "blackout") { double ms = 0; is >> ms; blackout_until = mono_ns() + uint64_t(ms * 1e6); rep << "blackout " << ms << "ms"; }
            else if (cmd == "clear") { drop_p = burst_p = reorder_p = dup_p = 0; burst_left = 0; delay_ns = jitter_ns = 0; blackout_until = 0; rep << "cleared"; }
            else if (cmd == "status") {
                rep << "rx " << rx << " sent " << sent << " dropped " << dropped << " dropped_msgs " << dropped_msgs << " dups " << dups
                    << " reordered " << reordered << " delayed " << delayed << " | drop " << drop_p << " burst " << burst_p << "/" << burst_len
                    << " reorder " << reorder_p << "/" << reorder_max << " dup " << dup_p << " delay_ns " << delay_ns;
            } else rep << "commands: drop p | burst p len | reorder p max | dup p | delay_us d j | blackout ms | clear | status";
            rep << "\n";
            std::string r = rep.str();
            sendto(cfd, r.data(), r.size(), 0, reinterpret_cast<sockaddr*>(&from), fl);
            std::fprintf(stderr, "relay: %s", r.c_str());
        }
        // packets
        for (int k = 0; k < 64; ++k) {
            ssize_t n = recv(rfd, buf, sizeof buf, 0);
            if (n < 0) break;
            idle = false; ++rx;
            uint64_t now = mono_ns();
            for (auto& h : held) if (h.after_packets > 0) --h.after_packets;
            if (now < blackout_until) { log_drop(buf, size_t(n)); continue; }
            if (burst_left > 0) { --burst_left; log_drop(buf, size_t(n)); continue; }
            if (burst_p > 0 && burst_len > 0 && rng.chance(burst_p)) {
                burst_left = burst_len - 1; log_drop(buf, size_t(n));
                if (burst_p >= 1.0) burst_p = 0;  // one-shot
                continue;
            }
            if (drop_p > 0 && rng.chance(drop_p)) { log_drop(buf, size_t(n)); continue; }
            int copies = (dup_p > 0 && rng.chance(dup_p)) ? 2 : 1;
            if (copies == 2) ++dups;
            for (int c = 0; c < copies; ++c) {
                if (reorder_p > 0 && reorder_max > 0 && rng.chance(reorder_p)) {
                    held.push_back({0, int64_t(1 + rng.below(uint64_t(reorder_max))), std::vector<uint8_t>(buf, buf + n)});
                    ++reordered;
                } else if (delay_ns > 0) {
                    uint64_t j = jitter_ns ? rng.below(jitter_ns + 1) : 0;
                    held.push_back({now + delay_ns + j, -1, std::vector<uint8_t>(buf, buf + n)});
                    ++delayed;
                } else send(buf, size_t(n));
            }
        }
        // releases
        uint64_t now = mono_ns();
        for (auto it = held.begin(); it != held.end();) {
            bool rel = it->after_packets >= 0 ? it->after_packets == 0 : now >= it->release_ns;
            // never hold reordered packets forever when the feed goes quiet
            if (it->after_packets > 0 && idle && now - last_flush > 50000000ULL) rel = true;
            if (rel) { send(it->data.data(), it->data.size()); it = held.erase(it); }
            else ++it;
        }
        if (!idle) last_flush = now;
        if (idle && held.empty()) usleep(20);
        if (dl && now - last_flush > 100000000ULL) std::fflush(dl);
    }
    if (dl) std::fclose(dl);
    std::fprintf(stderr, "relay: rx %" PRIu64 " sent %" PRIu64 " dropped %" PRIu64 " (msgs %" PRIu64 ") dups %" PRIu64 " reordered %" PRIu64 "\n",
                 rx, sent, dropped, dropped_msgs, dups, reordered);
    return 0;
}
