// Networked feed handler (Steps 5.1-5.3): multicast (or unicast) receive with recvmmsg and
// kernel timestamps (SO_TIMESTAMPNS), a unicast re-request socket, and a non-blocking
// GLIMPSE-like snapshot client, all driving the Sequencer. Single-threaded; T1 in the client,
// the whole feed side in the agent simulator.
//
// Out must provide:
//   void on_md(uint64_t seq, const uint8_t* msg, uint16_t len, bool from_snapshot, const PacketCtx&);
//   void on_reset();
//   void on_state(FeedState, bool stale);
//   void on_recovered(uint64_t gap_ns);
//   void on_snapshot_done(uint64_t next_seq, uint64_t orders, uint64_t load_ns);
#pragma once
#include <sys/socket.h>
#include <time.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <string>

#include "client/sequencer.h"
#include "common/clock.h"
#include "net/net.h"
#include "protocol/moldudp64.h"
#include "protocol/snapshot.h"
#include "protocol/soupbintcp.h"

namespace ttt::client {

struct PacketCtx {
    uint64_t t0_tsc = 0;      // when recvmmsg returned
    uint64_t kernel_ns = 0;   // SO_TIMESTAMPNS (realtime)
    uint64_t t0_real = 0;     // realtime at T0 (for kernel-to-user)
};

struct FeedConfig {
    std::string feed = "239.192.1.2:30002";
    std::string iface = "127.0.0.1";
    std::string rerequest = "127.0.0.1:30300";
    std::string snapshot = "127.0.0.1:30200";
    std::string user = "SNAP01", password = "pass";
    int batch = 32;           // recvmmsg batch (1 = one syscall per packet; OPT-03 experiment)
    int rcvbuf = 16 << 20;
    SeqConfig seq;
};

struct FeedStats {
    uint64_t recv_calls = 0, recv_packets = 0, recovery_packets = 0, snapshot_msgs = 0, snapshot_connect_fail = 0;
    uint64_t snapshot_orders_last = 0, snapshot_ns_last = 0;
};

template <class Out>
class FeedHandler {
public:
    static constexpr int kMaxBatch = 64;

    FeedHandler(Out& out, FeedConfig cfg) : out_(out), cfg_(std::move(cfg)), seq_(*this, cfg_.seq) {
        if (cfg_.batch < 1) cfg_.batch = 1;
        if (cfg_.batch > kMaxBatch) cfg_.batch = kMaxBatch;
    }
    ~FeedHandler() { close_snapshot(); }

    void open() {
        feed_fd_ = net::udp_feed_receiver(net::Addr::parse(cfg_.feed), cfg_.iface, cfg_.rcvbuf, true);
        rec_fd_ = net::udp_bind("127.0.0.1", 0, cfg_.rcvbuf);
        rr_addr_ = net::Addr::parse(cfg_.rerequest);
        snap_addr_ = net::Addr::parse(cfg_.snapshot);
        for (int i = 0; i < kMaxBatch; ++i) {
            iov_[i] = {bufs_[i], sizeof bufs_[i]};
            std::memset(&msgs_[i], 0, sizeof msgs_[i]);
            msgs_[i].msg_hdr.msg_iov = &iov_[i];
            msgs_[i].msg_hdr.msg_iovlen = 1;
            msgs_[i].msg_hdr.msg_control = cbufs_[i];
            msgs_[i].msg_hdr.msg_controllen = sizeof cbufs_[i];
        }
    }

    // One iteration: receive what is there, drive the snapshot client and timers.
    // Returns the number of packets processed (0 = idle).
    int poll(uint64_t now) {
        int n = recv_batch(feed_fd_, now, false);
        n += recv_batch(rec_fd_, now, true);
        snapshot_step(now);
        if (now - last_timer_ >= 1000000) { seq_.on_timer(now); last_timer_ = now; }  // 1 ms tick
        return n;
    }
    // Force a resync (e.g. downstream queue overflowed and the consumer's book is now wrong).
    void force_snapshot(uint64_t now) { seq_.force_resync(now); }

    Sequencer<FeedHandler>& sequencer() { return seq_; }
    const Sequencer<FeedHandler>& sequencer() const { return seq_; }
    const FeedStats& stats() const { return fst_; }
    int feed_fd() const { return feed_fd_; }

    // ---- Env interface for the Sequencer ---------------------------------------------------
    void deliver(uint64_t seq, const uint8_t* m, uint16_t len, uint64_t) { out_.on_md(seq, m, len, false, ctx_); }
    void snapshot_msg(const uint8_t* m, uint16_t len) { ++snap_orders_; out_.on_md(0, m, len, true, ctx_); }
    void reset_books() { out_.on_reset(); }
    void send_request(const mold::Session& s, uint64_t seq, uint16_t count) {
        uint8_t b[mold::kRequestLen];
        mold::Request r{s, seq, count};
        mold::encode(r, b);
        sendto(rec_fd_, b, sizeof b, 0, rr_addr_.ptr(), sizeof rr_addr_.sa);
    }
    void start_snapshot() { snap_wanted_ = true; }
    void state_changed(FeedState s, bool stale) { out_.on_state(s, stale); }
    void recovered(uint64_t ns) { out_.on_recovered(ns); }

private:
    int recv_batch(int fd, uint64_t now, bool recovery) {
        if (fd < 0) return 0;
        for (int i = 0; i < cfg_.batch; ++i) msgs_[i].msg_hdr.msg_controllen = sizeof cbufs_[i];
        int n = recvmmsg(fd, msgs_, unsigned(cfg_.batch), MSG_DONTWAIT, nullptr);
        ++fst_.recv_calls;
        if (n <= 0) return 0;
        ctx_.t0_tsc = rdtsc();
        ctx_.t0_real = realtime_ns();
        for (int i = 0; i < n; ++i) {
            ctx_.kernel_ns = 0;
            for (cmsghdr* c = CMSG_FIRSTHDR(&msgs_[i].msg_hdr); c; c = CMSG_NXTHDR(&msgs_[i].msg_hdr, c)) {
                if (c->cmsg_level == SOL_SOCKET && c->cmsg_type == SCM_TIMESTAMPNS) {
                    timespec ts; std::memcpy(&ts, CMSG_DATA(c), sizeof ts);
                    ctx_.kernel_ns = uint64_t(ts.tv_sec) * 1000000000ULL + uint64_t(ts.tv_nsec);
                }
            }
            if (recovery) ++fst_.recovery_packets; else ++fst_.recv_packets;
            seq_.on_packet(bufs_[i], msgs_[i].msg_len, now);
        }
        return n;
    }

    // ---- snapshot client (non-blocking SoupBinTCP) -----------------------------------------
    struct SnapHandler {
        FeedHandler* fh; uint64_t now;
        void on_packet(char type, const uint8_t* p, size_t n) { fh->on_snap_packet(type, p, n, now); }
    };
    void on_snap_packet(char type, const uint8_t* p, size_t n, uint64_t now) {
        if (snap_done_) return;
        switch (type) {
            case 'A': break;  // login accepted
            case 'J': snap_failed_ = true; break;
            case 'S': {
                uint64_t next;
                if (n > 0 && p[0] == uint8_t(snap::kSnapshotEnd) && snap::decode_end(p, n, next)) {
                    snap_done_ = true;
                    ++fst_.snapshot_msgs;
                    fst_.snapshot_orders_last = snap_orders_;
                    fst_.snapshot_ns_last = mono_ns() - snap_t0_;
                    out_.on_snapshot_done(next, snap_orders_, fst_.snapshot_ns_last);
                    seq_.on_snapshot_end(next, now);
                } else {
                    ++fst_.snapshot_msgs;
                    seq_.on_snapshot_message(p, uint16_t(n));
                }
                break;
            }
            default: break;
        }
    }
    void close_snapshot() {
        if (snap_fd_ >= 0) { ::close(snap_fd_); snap_fd_ = -1; }
        snap_state_ = SnapIdle;
    }
    void snapshot_step(uint64_t now) {
        if (snap_wanted_) {  // (re)start: deferred here so sequencer callbacks never re-enter socket code
            snap_wanted_ = false;
            close_snapshot();
            snap_fd_ = net::tcp_connect(snap_addr_);
            if (snap_fd_ < 0) { ++fst_.snapshot_connect_fail; seq_.on_snapshot_failed(now); return; }
            snap_state_ = SnapConnecting; snap_done_ = snap_failed_ = false; snap_orders_ = 0;
            snap_t0_ = mono_ns();
            snap_fr_.reset();
        }
        if (snap_state_ == SnapConnecting) {
            int st = net::tcp_connect_status(snap_fd_);
            if (st < 0) { ++fst_.snapshot_connect_fail; close_snapshot(); seq_.on_snapshot_failed(now); return; }
            if (st == 0) return;
            uint8_t b[64]; size_t k = soup::encode_login(b, cfg_.user, cfg_.password, "", 1);
            if (::send(snap_fd_, b, k, MSG_NOSIGNAL) != ssize_t(k)) { close_snapshot(); seq_.on_snapshot_failed(now); return; }
            snap_state_ = SnapReceiving;
        }
        if (snap_state_ == SnapReceiving) {
            for (int k = 0; k < 64; ++k) {
                ssize_t n = recv(snap_fd_, snap_fr_.write_ptr(), snap_fr_.write_space(), MSG_DONTWAIT);
                if (n == 0) {  // server closed after Z
                    bool ok = snap_done_;
                    close_snapshot();
                    if (!ok) seq_.on_snapshot_failed(now);
                    return;
                }
                if (n < 0) return;
                snap_fr_.commit(size_t(n));
                SnapHandler h{this, now};
                if (!snap_fr_.process(h) || snap_failed_) { close_snapshot(); seq_.on_snapshot_failed(now); return; }
                if (snap_done_) { close_snapshot(); return; }
            }
        }
    }

    Out& out_;
    FeedConfig cfg_;
    Sequencer<FeedHandler> seq_;
    int feed_fd_ = -1, rec_fd_ = -1, snap_fd_ = -1;
    net::Addr rr_addr_, snap_addr_;
    enum { SnapIdle, SnapConnecting, SnapReceiving } snap_state_ = SnapIdle;
    bool snap_wanted_ = false, snap_done_ = false, snap_failed_ = false;
    uint64_t snap_orders_ = 0, snap_t0_ = 0, last_timer_ = 0;
    soup::FrameReader<65536> snap_fr_;
    PacketCtx ctx_;
    FeedStats fst_;
    mmsghdr msgs_[kMaxBatch];
    iovec iov_[kMaxBatch];
    uint8_t bufs_[kMaxBatch][2048];
    alignas(8) char cbufs_[kMaxBatch][64];
};

}  // namespace ttt::client
