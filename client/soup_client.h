// SoupBinTCP client session (Step 7.1), used by the gateway thread (T3) and by every agent.
//   DISCONNECTED -> CONNECTING -> LOGIN_SENT -> LOGGED_IN -> (dead/closed) -> RECONNECT_WAIT
//   (backoff 100 ms -> 200 ms -> ... max 5 s) -> CONNECTING
// Sequenced messages carry no number on the wire: we count them from Login Accepted. On
// reconnect we log in with requested_sequence = next_expected, the exchange replays what we
// missed, and anything already processed is skipped (idempotent).
// Fixed-size buffers only; no allocation after construction.
#pragma once
#include <sys/socket.h>
#include <unistd.h>

#include <cstdint>
#include <cstring>
#include <string>

#include "net/net.h"
#include "protocol/soupbintcp.h"

namespace ttt::client {

enum class SoupState : uint8_t { Disconnected, Connecting, LoginSent, LoggedIn, ReconnectWait };
inline const char* to_string(SoupState s) {
    switch (s) {
        case SoupState::Disconnected: return "DISCONNECTED";
        case SoupState::Connecting: return "CONNECTING";
        case SoupState::LoginSent: return "LOGIN_SENT";
        case SoupState::LoggedIn: return "LOGGED_IN";
        case SoupState::ReconnectWait: return "RECONNECT_WAIT";
    }
    return "?";
}

struct SoupClientConfig {
    std::string server = "127.0.0.1:30100";
    std::string user = "CLA001", password = "pass";
    uint64_t heartbeat_ns = 1000000000ULL;
    uint64_t timeout_ns = 3000000000ULL;
    uint64_t backoff_min_ns = 100000000ULL, backoff_max_ns = 5000000000ULL;
    uint64_t first_login_seq = 1;  // 1 = replay the whole day (rebuild state), 0 = only new
    int sndbuf = 1 << 20;
};

struct SoupStats {
    uint64_t connects = 0, logins = 0, login_rejects = 0, disconnects = 0, seq_msgs = 0, dup_skipped = 0;
    uint64_t heartbeats_sent = 0, heartbeats_rx = 0, bytes_out = 0, out_full = 0, last_login_next = 0, session_changes = 0;
};

class SoupClient {
public:
    static constexpr size_t kOut = 1 << 18;

    void init(const SoupClientConfig& c) { cfg_ = c; addr_ = net::Addr::parse(c.server); next_expected_ = c.first_login_seq; }

    // Handler: on_sequenced(uint64_t seq, const uint8_t* msg, size_t len), on_logged_in(uint64_t next),
    //          on_disconnected(), on_login_rejected(char), on_end_of_session()
    template <class H>
    void poll(uint64_t now, H& h) {
        switch (state_) {
            case SoupState::Disconnected: start_connect(now); break;
            case SoupState::ReconnectWait: if (now >= retry_at_) start_connect(now); break;
            case SoupState::Connecting: {
                int st = net::tcp_connect_status(fd_);
                if (st < 0) { fail(now, h); return; }
                if (now - state_since_ > cfg_.timeout_ns) { fail(now, h); return; }
                if (st == 0) return;
                net::set_int_opt(fd_, SOL_SOCKET, SO_SNDBUF, cfg_.sndbuf);
                uint8_t b[64];
                size_t k = soup::encode_login(b, cfg_.user, cfg_.password, "", next_expected_);
                out_len_ = out_off_ = 0;
                append(b, k);
                flush();
                state_ = SoupState::LoginSent; state_since_ = now; last_rx_ = now;
                break;
            }
            default: break;
        }
        if (state_ != SoupState::LoginSent && state_ != SoupState::LoggedIn) return;
        // receive
        for (int k = 0; k < 16; ++k) {
            ssize_t n = recv(fd_, fr_.write_ptr(), fr_.write_space(), MSG_DONTWAIT);
            if (n == 0) { fail(now, h); return; }
            if (n < 0) { if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) { fail(now, h); return; } break; }
            fr_.commit(size_t(n));
            last_rx_ = now;
            Dispatch<H> d{this, &h, now};
            if (!fr_.process(d)) { fail(now, h); return; }
            if (state_ != SoupState::LoginSent && state_ != SoupState::LoggedIn) return;  // rejected/ended inside
        }
        if (now - last_rx_ > cfg_.timeout_ns) { fail(now, h); return; }  // dead link
        if (state_ == SoupState::LoggedIn && now - last_tx_ >= cfg_.heartbeat_ns) {
            uint8_t b[4]; size_t k = soup::encode_simple(b, 'R'); append(b, k); ++st_.heartbeats_sent;
        }
        if (!flush()) { fail(now, h); return; }
        if (last_tx_sent_) { last_tx_ = now; last_tx_sent_ = false; }
    }

    // Queue one OUCH message. False if not logged in or the buffer is full (never blocks).
    bool send_unsequenced(const uint8_t* m, size_t n) {
        if (state_ != SoupState::LoggedIn) return false;
        uint8_t b[soup::kMaxPayload + 3];
        size_t k = soup::encode_unsequenced(b, m, n);
        if (!append(b, k)) { ++st_.out_full; return false; }
        return true;
    }
    // Push queued bytes to the kernel. False on a fatal socket error.
    bool flush() {
        while (out_off_ < out_len_) {
            ssize_t n = ::send(fd_, out_ + out_off_, out_len_ - out_off_, MSG_NOSIGNAL | MSG_DONTWAIT);
            if (n > 0) { out_off_ += size_t(n); st_.bytes_out += uint64_t(n); last_tx_sent_ = true; continue; }
            if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
            if (n < 0 && errno == EINTR) continue;
            return false;
        }
        if (out_off_ == out_len_) out_off_ = out_len_ = 0;
        return true;
    }
    // Drill support: close the TCP connection right now (as if the network died).
    template <class H> void drop(uint64_t now, H& h) { if (fd_ >= 0) fail(now, h); }
    void logout() {
        if (state_ == SoupState::LoggedIn) { uint8_t b[4]; size_t k = soup::encode_simple(b, 'O'); append(b, k); flush(); }
    }
    void close_now() { if (fd_ >= 0) { ::close(fd_); fd_ = -1; } state_ = SoupState::Disconnected; }

    SoupState state() const { return state_; }
    bool logged_in() const { return state_ == SoupState::LoggedIn; }
    uint64_t next_expected() const { return next_expected_; }
    bool session_changed() const { return session_changed_; }
    void set_next_expected(uint64_t s) { next_expected_ = s; }
    const SoupStats& stats() const { return st_; }
    size_t out_pending() const { return out_len_ - out_off_; }
    uint64_t last_tx() const { return last_tx_; }
    void mark_tx(uint64_t now) { last_tx_ = now; }

private:
    template <class H>
    struct Dispatch {
        SoupClient* c; H* h; uint64_t now;
        void on_packet(char type, const uint8_t* p, size_t n) { c->on_packet(type, p, n, now, *h); }
    };
    template <class H>
    void on_packet(char type, const uint8_t* p, size_t n, uint64_t now, H& h) {
        switch (type) {
            case 'A': {  // login accepted: Session(10) + next seq(20)
                if (n < 30) return;
                uint64_t next = soup::parse_ascii_u64(p + 10, 20);
                // A different session id = the exchange restarted (new sequence space): start over.
                session_changed_ = have_session_ && std::memcmp(session_, p, 10) != 0;
                if (session_changed_) { next_expected_ = next; ++st_.session_changes; }
                std::memcpy(session_, p, 10); have_session_ = true;
                cur_seq_ = next;
                if (next_expected_ == 0 || next_expected_ < next) next_expected_ = next;
                state_ = SoupState::LoggedIn; state_since_ = now;
                backoff_ = cfg_.backoff_min_ns;
                ++st_.logins; st_.last_login_next = next;
                h.on_logged_in(next);
                break;
            }
            case 'J': ++st_.login_rejects; h.on_login_rejected(n ? char(p[0]) : '?'); fail_quiet(now); break;
            case 'S': {
                uint64_t s = cur_seq_++;
                if (s < next_expected_) { ++st_.dup_skipped; return; }  // already processed (idempotent)
                next_expected_ = s + 1;
                ++st_.seq_msgs;
                h.on_sequenced(s, p, n);
                break;
            }
            case 'H': ++st_.heartbeats_rx; break;
            case 'Z': h.on_end_of_session(); break;
            default: break;
        }
    }
    bool append(const uint8_t* p, size_t n) {
        if (out_len_ + n > kOut) {
            if (out_off_ > 0) { std::memmove(out_, out_ + out_off_, out_len_ - out_off_); out_len_ -= out_off_; out_off_ = 0; }
            if (out_len_ + n > kOut) return false;
        }
        std::memcpy(out_ + out_len_, p, n); out_len_ += n;
        return true;
    }
    void start_connect(uint64_t now) {
        fd_ = net::tcp_connect(addr_);
        ++st_.connects;
        fr_.reset();
        state_since_ = now;
        if (fd_ < 0) { state_ = SoupState::ReconnectWait; retry_at_ = now + backoff_; bump_backoff(); return; }
        state_ = SoupState::Connecting;
    }
    void bump_backoff() { backoff_ = backoff_ * 2 > cfg_.backoff_max_ns ? cfg_.backoff_max_ns : backoff_ * 2; }
    void fail_quiet(uint64_t now) {
        if (fd_ >= 0) { ::close(fd_); fd_ = -1; }
        state_ = SoupState::ReconnectWait;
        retry_at_ = now + backoff_;
        bump_backoff();
        out_len_ = out_off_ = 0;
    }
    template <class H>
    void fail(uint64_t now, H& h) {
        bool was = state_ == SoupState::LoggedIn;
        fail_quiet(now);
        ++st_.disconnects;
        if (was) h.on_disconnected();
    }

    SoupClientConfig cfg_;
    net::Addr addr_;
    int fd_ = -1;
    SoupState state_ = SoupState::Disconnected;
    uint64_t state_since_ = 0, retry_at_ = 0, last_rx_ = 0, last_tx_ = 0;
    uint64_t backoff_ = 100000000ULL;
    uint64_t next_expected_ = 1, cur_seq_ = 1;
    bool last_tx_sent_ = false, have_session_ = false, session_changed_ = false;
    char session_[10] = {};
    soup::FrameReader<65536> fr_;
    uint8_t out_[kOut];
    size_t out_off_ = 0, out_len_ = 0;
    SoupStats st_;
};

}  // namespace ttt::client
