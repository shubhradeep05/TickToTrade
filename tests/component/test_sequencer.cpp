// Scripted sequencer tests (§16.3) plus a randomized loss/reorder/duplicate soak that checks
// invariant 8: every sequence number is applied exactly once, in order.
#define TTT_TEST_MAIN
#include "common/test.h"

#include <deque>
#include <vector>

#include "client/sequencer.h"
#include "common/rng.h"
#include "protocol/itch.h"

using namespace ttt;
using client::FeedState;

struct FakeEnv {
    std::vector<uint64_t> delivered;
    std::vector<std::pair<uint64_t, uint16_t>> requests;
    int snapshots = 0, resets = 0, snap_msgs = 0;
    std::vector<FeedState> states;
    bool stale = false;
    uint64_t recovered_n = 0;
    bool order_ok = true;
    void deliver(uint64_t seq, const uint8_t* m, uint16_t len, uint64_t) {
        // payload carries its own seq (ITCH D ref) so we also check the right bytes were applied
        uint64_t ref = load_be64(m + 11);
        if (len != 19 || ref != seq) order_ok = false;
        if (!delivered.empty() && seq != delivered.back() + 1) order_ok = false;
        delivered.push_back(seq);
    }
    void snapshot_msg(const uint8_t*, uint16_t) { ++snap_msgs; }
    void reset_books() { ++resets; delivered.clear(); }
    void send_request(const mold::Session&, uint64_t s, uint16_t c) { requests.push_back({s, c}); }
    void start_snapshot() { ++snapshots; }
    void state_changed(FeedState s, bool st) { states.push_back(s); stale = st; }
    void recovered(uint64_t) { ++recovered_n; }
};

static mold::Session SA = mold::Session::from("SESSA"), SB = mold::Session::from("SESSB");

static std::vector<uint8_t> pkt(uint64_t first, int count, const mold::Session& s = SA) {
    mold::PacketBuilder b; b.reset(s, first);
    for (int i = 0; i < count; ++i) {
        itch::OrderDelete d; d.ref = first + uint64_t(i); uint8_t m[32]; size_t n = itch::encode(d, m);
        b.try_append(m, uint16_t(n));
    }
    auto p = b.finish();
    return {p.begin(), p.end()};
}
static std::vector<uint8_t> hb(uint64_t next, const mold::Session& s = SA) {
    mold::PacketBuilder b; b.reset(s, next); auto p = b.heartbeat(); return {p.begin(), p.end()};
}

struct Rig {
    FakeEnv env;
    client::SeqConfig cfg;
    std::unique_ptr<client::Sequencer<FakeEnv>> seq;
    uint64_t now = 1000;
    explicit Rig(client::SeqConfig c = {}) : cfg(c) { seq = std::make_unique<client::Sequencer<FakeEnv>>(env, cfg); }
    void send(const std::vector<uint8_t>& p) { seq->on_packet(p.data(), p.size(), now); }
    void tick(uint64_t dt) { now += dt; seq->on_timer(now); }
    // join at a session where the next message is `next`
    void go_live(uint64_t next) {
        send(hb(next));
        CHECK(seq->state() == FeedState::SnapshotLoading);
        seq->on_snapshot_end(next, now);
        CHECK(seq->state() == FeedState::Live);
    }
    std::vector<uint64_t> range(uint64_t a, uint64_t b) { std::vector<uint64_t> v; for (uint64_t i = a; i <= b; ++i) v.push_back(i); return v; }
};

TEST(in_order_no_requests) {
    Rig r; r.go_live(1);
    for (uint64_t s = 1; s <= 5; ++s) r.send(pkt(s, 1));
    CHECK(r.env.delivered == r.range(1, 5));
    CHECK(r.env.requests.empty());
    CHECK(r.env.order_ok);
}

TEST(gap_recovered_by_one_request) {
    Rig r; r.go_live(1);
    r.send(pkt(1, 1)); r.send(pkt(2, 1)); r.send(pkt(4, 1));
    REQUIRE(r.env.requests.size() == 1);
    CHECK_EQ(r.env.requests[0].first, 3ULL); CHECK_EQ(int(r.env.requests[0].second), 1);
    CHECK(r.seq->state() == FeedState::Recovering);
    r.send(pkt(5, 1));
    CHECK_EQ(r.env.requests.size(), size_t(1));  // no self-made storm
    r.send(pkt(3, 1));                           // re-request reply
    CHECK(r.env.delivered == r.range(1, 5));
    CHECK(r.seq->state() == FeedState::Live);
    CHECK(r.env.order_ok);
    CHECK_EQ(r.seq->stats().gaps_recovered, 1ULL);
}

TEST(reorder_harmless) {
    Rig r; r.go_live(1);
    r.send(pkt(1, 1)); r.send(pkt(3, 1)); r.send(pkt(2, 1));
    CHECK(r.env.delivered == r.range(1, 3));
    CHECK(r.seq->state() == FeedState::Live);
    r.send(pkt(2, 1));  // the (harmless) re-request reply arrives late -> duplicate
    CHECK(r.env.delivered == r.range(1, 3));
    CHECK(r.env.order_ok);
}

TEST(duplicates_dropped) {
    Rig r; r.go_live(1);
    r.send(pkt(1, 1)); r.send(pkt(2, 1)); r.send(pkt(2, 1)); r.send(pkt(3, 1));
    CHECK(r.env.delivered == r.range(1, 3));
    CHECK_EQ(r.seq->stats().dup_packets, 1ULL);
    // partial overlap: packet 2..5 after 1..3 applies only 4,5
    r.send(pkt(2, 4));
    CHECK(r.env.delivered == r.range(1, 5));
    CHECK(r.env.order_ok);
}

TEST(heartbeat_reveals_trailing_gap) {
    Rig r; r.go_live(1);
    r.send(pkt(1, 1)); r.send(pkt(2, 1)); r.send(hb(5));
    REQUIRE(r.env.requests.size() == 1);
    CHECK_EQ(r.env.requests[0].first, 3ULL); CHECK_EQ(int(r.env.requests[0].second), 2);
    r.send(pkt(3, 2));
    CHECK(r.env.delivered == r.range(1, 4));
    CHECK(r.seq->state() == FeedState::Live);
}

TEST(outside_window_falls_back_to_snapshot) {
    client::SeqConfig c; c.max_retries = 3; c.retry_base_ns = 5000000;
    Rig r(c); r.go_live(1);
    r.send(pkt(1, 1)); r.send(pkt(200, 1));
    CHECK_EQ(r.env.requests.size(), size_t(1));
    CHECK_EQ(int(r.env.requests[0].second), 198);  // 2..199
    int snaps_before = r.env.snapshots;
    for (int i = 0; i < 20 && r.seq->state() == FeedState::Recovering; ++i) r.tick(50000000);  // silence
    CHECK_EQ(r.env.requests.size(), size_t(4));          // 1 + 3 retries
    CHECK(r.seq->state() == FeedState::SnapshotLoading);
    CHECK_EQ(r.env.snapshots, snaps_before + 1);
    // snapshot covers up to 199; pending 200 is then applied
    r.seq->on_snapshot_end(200, r.now);
    CHECK(r.seq->state() == FeedState::Live);
    CHECK(r.env.delivered == std::vector<uint64_t>{200});
}

TEST(session_change_resyncs) {
    Rig r; r.go_live(1);
    for (uint64_t s = 1; s <= 10; ++s) r.send(pkt(s, 1));
    CHECK_EQ(r.seq->expected(), 11ULL);
    int resets = r.env.resets;
    r.send(pkt(1, 3, SB));
    CHECK(r.seq->state() == FeedState::SnapshotLoading);
    CHECK_EQ(r.env.resets, resets + 1);
    CHECK_EQ(r.seq->stats().session_changes, 1ULL);
    r.seq->on_snapshot_end(1, r.now);
    CHECK(r.env.delivered == r.range(1, 3));
    CHECK(r.seq->session() == SB);
}

TEST(lost_replies_retry_with_backoff) {
    Rig r; r.go_live(1);
    r.send(pkt(1, 1)); r.send(pkt(3, 1));
    CHECK_EQ(r.env.requests.size(), size_t(1));
    r.tick(4000000);  CHECK_EQ(r.env.requests.size(), size_t(1));  // before 5 ms: no retry
    r.tick(2000000);  CHECK_EQ(r.env.requests.size(), size_t(2));  // 1st retry
    r.tick(6000000);  CHECK_EQ(r.env.requests.size(), size_t(2));  // backoff now 10 ms
    r.tick(5000000);  CHECK_EQ(r.env.requests.size(), size_t(3));  // 2nd retry
    r.send(pkt(2, 1));                                              // 3rd attempt answered
    CHECK(r.env.delivered == r.range(1, 3));
    CHECK(r.seq->state() == FeedState::Live);
}

TEST(late_join_snapshot_overlap) {
    Rig r;
    // join mid-stream: buffer 5..10 while the snapshot loads (DD-29)
    for (uint64_t s = 5; s <= 10; ++s) r.send(pkt(s, 1));
    CHECK(r.seq->state() == FeedState::SnapshotLoading);
    CHECK_EQ(r.env.snapshots, 1);
    CHECK(r.env.delivered.empty());
    uint8_t m[64]; itch::AddOrder a; size_t n = itch::encode(a, m);
    r.seq->on_snapshot_message(m, uint16_t(n));
    r.seq->on_snapshot_end(7, r.now);  // snapshot already contains 1..6
    CHECK(r.env.delivered == r.range(7, 10));
    CHECK_EQ(r.env.snap_msgs, 1);
    CHECK(r.seq->state() == FeedState::Live);
}

TEST(snapshot_then_gap_before_buffer) {
    Rig r;
    r.send(pkt(20, 2));          // buffered
    r.seq->on_snapshot_end(15, r.now);  // gap 15..19 between snapshot and buffer
    CHECK(r.seq->state() == FeedState::Recovering);
    REQUIRE(!r.env.requests.empty());
    CHECK_EQ(r.env.requests.back().first, 15ULL); CHECK_EQ(int(r.env.requests.back().second), 5);
    r.send(pkt(15, 5));
    CHECK(r.env.delivered == r.range(15, 21));
}

TEST(pending_overflow_snapshot) {
    client::SeqConfig c; c.pending_capacity = 64;
    Rig r(c); r.go_live(1);
    r.send(pkt(1, 1));
    r.send(pkt(100, 1));  // 99 ahead > 64 capacity
    CHECK(r.seq->state() == FeedState::SnapshotLoading);
    CHECK_EQ(r.seq->stats().pending_overflow, 1ULL);
}

TEST(stale_flag) {
    client::SeqConfig c; c.stale_ns = 100000000;
    Rig r(c); r.go_live(1);
    r.send(pkt(1, 1));
    CHECK(r.seq->tradable());
    r.tick(50000000); CHECK(!r.seq->stale());
    r.tick(60000000); CHECK(r.seq->stale()); CHECK(!r.seq->tradable());
    r.send(hb(2)); CHECK(!r.seq->stale()); CHECK(r.seq->tradable());
}

TEST(big_gap_chunked_requests) {
    client::SeqConfig c; c.max_request = 100;
    Rig r(c); r.go_live(1);
    r.send(pkt(1, 1)); r.send(pkt(351, 1));
    REQUIRE(r.env.requests.size() == 1);
    CHECK_EQ(int(r.env.requests[0].second), 100);
    // answer chunk by chunk; each satisfied chunk triggers the next request immediately
    for (int k = 0; k < 4 && r.seq->state() == FeedState::Recovering; ++k) {
        auto [s, n] = r.env.requests.back();
        for (uint64_t i = 0; i < n; i += 20) r.send(pkt(s + i, int(std::min<uint64_t>(20, n - i))));
    }
    CHECK(r.env.delivered == r.range(1, 351));
    CHECK_EQ(r.env.requests.size(), size_t(4));
    CHECK(r.env.order_ok);
}

TEST(end_of_session_trailing_gap) {
    Rig r; r.go_live(1);
    r.send(pkt(1, 3));
    mold::PacketBuilder b; b.reset(SA, 6); auto e = b.end_of_session();
    r.seq->on_packet(e.data(), e.size(), r.now);
    CHECK(r.seq->end_of_session());
    CHECK(r.seq->state() == FeedState::Recovering);
    r.send(pkt(4, 2));
    CHECK(r.seq->caught_up());
}

// Randomized: a network that drops, duplicates and reorders packets, and a recovery server
// that loses some replies. Everything must be applied exactly once, in order.
TEST(random_network_soak) {
    Rng rng(99);
    client::SeqConfig c; c.max_request = 50; c.max_retries = 1000;
    Rig r(c);
    const uint64_t N = 200000;
    std::deque<std::vector<uint8_t>> net;
    r.go_live(1);
    uint64_t next = 1;
    while (next <= N || !net.empty() || !r.seq->caught_up()) {
        if (next <= N) {
            int cnt = int(1 + rng.below(8));
            auto p = pkt(next, cnt); next += uint64_t(cnt);
            if (!rng.chance(0.05)) net.push_back(p);
            if (rng.chance(0.02)) net.push_back(p);
            if (rng.chance(0.05) && net.size() > 1) std::swap(net[net.size() - 1], net[net.size() - 2]);
        } else if (net.empty()) {
            r.send(hb(next));
        }
        if (!net.empty()) { r.send(net.front()); net.pop_front(); }
        // serve re-requests with 20% reply loss
        while (!r.env.requests.empty()) {
            auto [s, n] = r.env.requests.back(); r.env.requests.pop_back();
            if (rng.chance(0.2)) continue;
            uint64_t end = std::min<uint64_t>(s + n, next);
            for (uint64_t i = s; i < end; i += 10) net.push_front(pkt(i, int(std::min<uint64_t>(10, end - i))));
        }
        r.tick(1000000);
        if (r.now > 1000000000000ULL) break;
    }
    CHECK(r.env.order_ok);
    CHECK_EQ(r.env.delivered.size(), size_t(next - 1));  // last packet may overshoot N
    CHECK_EQ(r.seq->expected(), next);
    std::printf("  gaps %llu recovered %llu requests %llu retries %llu dups %llu\n",
                (unsigned long long)r.seq->stats().gaps, (unsigned long long)r.seq->stats().gaps_recovered,
                (unsigned long long)r.seq->stats().requests_sent, (unsigned long long)r.seq->stats().retries,
                (unsigned long long)r.seq->stats().dup_msgs);
}
