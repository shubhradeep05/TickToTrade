// The sequencer state machine (Step 5.2), the heart of the feed handler.
//   States: INIT -> SNAPSHOT_LOADING -> LIVE <-> RECOVERING -> (gap too old) -> SNAPSHOT_LOADING
//   STALE is a flag: no packet or heartbeat for > stale_ns.
// Rules per packet (start seq s, count c):
//   1 different session -> exchange restarted: drop books, snapshot
//   2 c == 0xFFFF       -> end of session (its seq still reveals a trailing gap)
//   3 c == 0 heartbeat  -> if s > expected there is a gap [expected, s-1]
//   4 s + c <= expected -> duplicate, drop and count
//   5 s <= expected < s+c -> in order (maybe partly duplicate): apply from expected, drain pending
//   6 s > expected      -> gap: buffer in pending, one re-request per gap per retry interval
//   7 timer             -> retry with backoff; after K retries -> snapshot recovery
// DD-26 never apply out of order. DD-27 book is stale while recovering. DD-28 bounded pending.
// DD-29 join the feed (buffer) before requesting the snapshot.
//
// Env (template, so tests can script it) must provide:
//   void deliver(uint64_t seq, const uint8_t* msg, uint16_t len, uint64_t now);   // live, in order
//   void snapshot_msg(const uint8_t* msg, uint16_t len);                          // snapshot R/A
//   void reset_books();
//   void send_request(const mold::Session&, uint64_t seq, uint16_t count);
//   void start_snapshot();                 // async; results via on_snapshot_end/on_snapshot_failed
//   void state_changed(FeedState, bool stale);
//   void recovered(uint64_t gap_ns);
#pragma once
#include <cstdint>
#include <algorithm>
#include <cstring>
#include <memory>

#include "protocol/moldudp64.h"

namespace ttt::client {

enum class FeedState : uint8_t { Init = 0, SnapshotLoading = 1, Live = 2, Recovering = 3 };
inline const char* to_string(FeedState s) {
    switch (s) {
        case FeedState::Init: return "INIT";
        case FeedState::SnapshotLoading: return "SNAPSHOT";
        case FeedState::Live: return "LIVE";
        case FeedState::Recovering: return "RECOVERING";
    }
    return "?";
}

struct SeqConfig {
    uint32_t pending_capacity = 65536;  // power of two (messages)
    uint16_t max_request = 1000;
    uint64_t retry_base_ns = 5000000;   // 5 ms, doubled per retry
    uint32_t max_retries = 5;
    uint64_t stale_ns = 600000000;      // 600 ms
    uint64_t snapshot_timeout_ns = 2000000000;
    bool start_from_seq1 = false;       // a replayed capture starting at seq 1 needs no snapshot
};

struct SeqStats {
    uint64_t packets = 0, msgs_applied = 0, dup_msgs = 0, dup_packets = 0, heartbeats = 0, eos = 0, malformed = 0;
    uint64_t gaps = 0, gaps_recovered = 0, gaps_to_snapshot = 0, gap_msgs_requested = 0, requests_sent = 0, retries = 0;
    uint64_t snapshots_started = 0, snapshots_done = 0, snapshot_failures = 0, session_changes = 0;
    uint64_t pending_overflow = 0, retry_exhausted = 0, stale_events = 0, pending_max = 0;
};

template <class Env>
class Sequencer {
public:
    static constexpr size_t kSlotData = 64;

    Sequencer(Env& env, SeqConfig cfg = {}) : env_(env), cfg_(cfg) {
        mask_ = cfg_.pending_capacity - 1;
        slots_ = std::make_unique<Slot[]>(cfg_.pending_capacity);
        clear_pending();
    }

    // ---- inputs -------------------------------------------------------------------------
    void on_packet(const uint8_t* p, size_t n, uint64_t now) {
        mold::PacketView v;
        if (!v.parse(p, n) || !v.valid()) { ++st_.malformed; return; }
        ++st_.packets;
        last_rx_ = now;
        if (stale_) { stale_ = false; env_.state_changed(state_, stale_); }

        if (state_ == FeedState::Init) {                       // first packet: adopt session, snapshot
            session_ = v.session;
            if (cfg_.start_from_seq1 && v.seq == 1) { expected_ = 1; env_.reset_books(); set_state(FeedState::Live); }
            else begin_snapshot(now);
        } else if (!(v.session == session_)) {                   // rule 1
            ++st_.session_changes;
            session_ = v.session;
            clear_pending();
            expected_ = high_ = 0; eos_ = false;
            begin_snapshot(now);
        }

        if (v.is_end_of_session()) {                             // rule 2
            ++st_.eos; eos_ = true;
            note_high(v.seq);
        } else if (v.is_heartbeat()) {                          // rule 3
            ++st_.heartbeats;
            note_high(v.seq);
        } else {
            uint64_t s = v.seq, c = v.count;
            if (state_ != FeedState::SnapshotLoading && s + c <= expected_) { ++st_.dup_packets; st_.dup_msgs += c; return; }  // rule 4
            v.for_each([&](uint64_t seq, const uint8_t* m, uint16_t len) { on_msg(seq, m, len, now); });
            note_high(s + c);
        }
        if (state_ == FeedState::Live || state_ == FeedState::Recovering) check_gap(now);
    }

    void on_timer(uint64_t now) {
        if (state_ != FeedState::Init && !stale_ && last_rx_ && now - last_rx_ > cfg_.stale_ns) {
            stale_ = true; ++st_.stale_events;
            env_.state_changed(state_, stale_);
        }
        if (state_ == FeedState::Recovering && now >= next_retry_) {  // rule 7
            if (retries_ >= cfg_.max_retries) {
                ++st_.retry_exhausted;
                begin_snapshot(now);
                return;
            }
            ++retries_; ++st_.retries;
            send_gap_request(now);
        }
        if (state_ == FeedState::SnapshotLoading && now - snapshot_started_ > cfg_.snapshot_timeout_ns) {
            ++st_.snapshot_failures;
            begin_snapshot(now);
        }
    }

    // Downstream lost data (e.g. a full queue): drop books and resync from a snapshot.
    void force_resync(uint64_t now) { begin_snapshot(now); }

    // ---- snapshot callbacks -------------------------------------------------------------
    void on_snapshot_message(const uint8_t* m, uint16_t len) {
        if (state_ == FeedState::SnapshotLoading) env_.snapshot_msg(m, len);
    }
    void on_snapshot_end(uint64_t next_seq, uint64_t now) {
        if (state_ != FeedState::SnapshotLoading) return;
        ++st_.snapshots_done;
        expected_ = next_seq;                    // messages < next_seq are inside the snapshot
        if (high_ < expected_) high_ = expected_;
        set_state(FeedState::Live);
        drain(now);
        check_gap(now);
    }
    void on_snapshot_failed(uint64_t now) {
        if (state_ != FeedState::SnapshotLoading) return;
        ++st_.snapshot_failures;
        begin_snapshot(now);
    }

    // ---- queries ------------------------------------------------------------------------
    FeedState state() const { return state_; }
    bool stale() const { return stale_; }
    bool tradable() const { return state_ == FeedState::Live && !stale_; }
    uint64_t expected() const { return expected_; }
    uint64_t high() const { return high_; }
    bool end_of_session() const { return eos_; }
    bool caught_up() const { return state_ == FeedState::Live && expected_ >= high_; }
    const mold::Session& session() const { return session_; }
    const SeqStats& stats() const { return st_; }
    uint64_t pending() const { return pending_n_; }

private:
    struct Slot { uint64_t seq; uint16_t len; uint8_t data[kSlotData]; };

    void set_state(FeedState s) { if (s != state_) { state_ = s; env_.state_changed(state_, stale_); } }

    void note_high(uint64_t next) { if (next > high_) high_ = next; }

    void on_msg(uint64_t seq, const uint8_t* m, uint16_t len, uint64_t now) {
        if (state_ == FeedState::SnapshotLoading) { store(seq, m, len); return; }
        if (seq < expected_) { ++st_.dup_msgs; return; }
        if (seq == expected_) {                                  // rule 5
            env_.deliver(seq, m, len, now);
            ++st_.msgs_applied;
            ++expected_;
            drain(now);
            return;
        }
        if (seq - expected_ >= cfg_.pending_capacity) {          // DD-28: too far ahead -> snapshot
            ++st_.pending_overflow;
            begin_snapshot(now);
            store(seq, m, len);
            return;
        }
        store(seq, m, len);                                      // rule 6 (request sent in check_gap)
    }

    void store(uint64_t seq, const uint8_t* m, uint16_t len) {
        Slot& s = slots_[seq & mask_];
        if (s.seq == seq) return;  // already buffered (duplicate)
        if (s.seq == kEmpty) ++pending_n_;
        s.seq = seq;
        s.len = len > kSlotData ? uint16_t(kSlotData) : len;
        std::memcpy(s.data, m, s.len);
        if (pending_n_ > st_.pending_max) st_.pending_max = pending_n_;
    }

    void drain(uint64_t now) {
        while (true) {
            Slot& s = slots_[expected_ & mask_];
            if (s.seq != expected_) {
                // A stale entry below expected can be recycled.
                if (s.seq != kEmpty && s.seq < expected_) { s.seq = kEmpty; --pending_n_; }
                return;
            }
            env_.deliver(expected_, s.data, s.len, now);
            ++st_.msgs_applied;
            s.seq = kEmpty; --pending_n_;
            ++expected_;
        }
    }

    void check_gap(uint64_t now) {
        if (high_ > expected_) {
            if (state_ == FeedState::Live) {
                set_state(FeedState::Recovering);
                ++st_.gaps;
                gap_start_ = now; retries_ = 0;
                send_gap_request(now);
            } else if (expected_ >= req_end_) {
                // The outstanding request was satisfied but more is missing: ask for the next chunk now.
                retries_ = 0;
                send_gap_request(now);
            }
        } else if (state_ == FeedState::Recovering) {
            ++st_.gaps_recovered;
            env_.recovered(now - gap_start_);
            set_state(FeedState::Live);
        }
    }

    void send_gap_request(uint64_t now) {
        // One request covers [first missing, last missing] within max_request: under steady loss
        // there are many small holes, and one request per hole would hit the exchange's
        // re-request rate limit (DD-21) and never catch up. Re-sent duplicates are dropped.
        uint64_t window_end = std::min<uint64_t>(high_, expected_ + cfg_.max_request);  // exclusive
        uint64_t last_missing = expected_;
        for (uint64_t s = window_end; s > expected_ + 1; --s)
            if (slots_[(s - 1) & mask_].seq != s - 1) { last_missing = s - 1; break; }
        uint64_t count = last_missing - expected_ + 1;
        env_.send_request(session_, expected_, uint16_t(count));
        ++st_.requests_sent; st_.gap_msgs_requested += count;
        req_end_ = expected_ + count;
        next_retry_ = now + (cfg_.retry_base_ns << (retries_ < 10 ? retries_ : 10));
    }

    void begin_snapshot(uint64_t now) {
        ++st_.snapshots_started;
        if (state_ == FeedState::Recovering) ++st_.gaps_to_snapshot;  // this gap is resolved by the snapshot
        env_.reset_books();
        set_state(FeedState::SnapshotLoading);
        snapshot_started_ = now;
        retries_ = 0; req_end_ = 0;
        env_.start_snapshot();
    }

    void clear_pending() {
        for (uint32_t i = 0; i < cfg_.pending_capacity; ++i) slots_[i].seq = kEmpty;
        pending_n_ = 0;
    }

    static constexpr uint64_t kEmpty = ~0ULL;
    Env& env_;
    SeqConfig cfg_;
    std::unique_ptr<Slot[]> slots_;
    uint64_t mask_ = 0, pending_n_ = 0;
    FeedState state_ = FeedState::Init;
    bool stale_ = false, eos_ = false;
    mold::Session session_{};
    uint64_t expected_ = 0, high_ = 0, req_end_ = 0;
    uint64_t last_rx_ = 0, gap_start_ = 0, next_retry_ = 0, snapshot_started_ = 0;
    uint32_t retries_ = 0;
    SeqStats st_;
};

}  // namespace ttt::client
