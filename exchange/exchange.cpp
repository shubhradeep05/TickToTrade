// TickToTrade exchange (Stage 3). One thread, epoll, level-triggered (DD-18):
//   order port (SoupBinTCP + OUCH-lite), snapshot server (GLIMPSE-like), MoldUDP64 publisher
//   with end-of-burst flushing (DD-19), retransmit store + rate-limited re-request server
//   (DD-20/21), in-loop consistent snapshots (DD-22), input journal (DD-51), control port.
// Modes:
//   exchange --config demo.conf [key=value ...]
//   exchange --config demo.conf --replay journal.bin --capture out.cap
#include <signal.h>
#include <sys/epoll.h>

#include <atomic>
#include <cinttypes>
#include <cstdio>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/clock.h"
#include "common/config.h"
#include "common/stats.h"
#include "common/symbols.h"
#include "common/token_bucket.h"
#include "exchange/capture.h"
#include "exchange/journal.h"
#include "exchange/matching_engine.h"
#include "exchange/retransmit_store.h"
#include "net/net.h"
#include "protocol/moldudp64.h"
#include "protocol/ouch_lite.h"
#include "protocol/snapshot.h"
#include "protocol/soupbintcp.h"

using namespace ttt;

static std::atomic<int> g_signals{0};
static void on_signal(int) { g_signals.fetch_add(1); }

static std::string make_session_id(const Config& c) {
    std::string s = c.get_str("session_id", "");
    if (!s.empty()) return s;
    // date + 2 base-36 chars from the second of the day, so a restart gets a new session id
    static const char* b36 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    uint64_t sec = WallClock::ns_since_midnight() / 1000000000ULL;
    std::string id = today_yyyymmdd();
    id += b36[(sec / 36) % 36]; id += b36[sec % 36];
    return id;
}

static std::vector<exch::SymbolInfo> engine_symbols(const Config& c) {
    std::vector<exch::SymbolInfo> v;
    for (auto& s : load_symbols(c)) v.push_back({itch::Stock::from(s.name), s.price, 100});
    return v;
}
static exch::EngineConfig engine_config(const Config& c) {
    exch::EngineConfig e;
    e.max_orders = uint32_t(c.get_int("max_orders", 1 << 20));
    e.max_shares = uint32_t(c.get_int("max_order_shares", 1000000));
    e.collar_pct = uint32_t(c.get_int("collar_pct", 10));
    return e;
}

// ======================================================================================
// Replay mode: journal -> engine (FakeClock) -> capture file.
// ======================================================================================
struct ReplaySink {
    mold::PacketBuilder pb;
    CaptureWriter cap;
    uint64_t now = 0, msgs = 0;
    template <class M> void pub(const M& m) {
        uint8_t b[64]; size_t n = itch::encode(m, b);
        if (!pb.try_append(b, uint16_t(n))) { flush(); pb.try_append(b, uint16_t(n)); }
        ++msgs;
    }
    template <class M> void priv(uint32_t, const M&) {}
    void flush() { if (!pb.empty()) { auto p = pb.finish(); cap.write(now, p.data(), uint16_t(p.size())); } }
};

static int run_replay(const Config& cfg, const std::string& journal, const std::string& capture) {
    std::FILE* f = std::fopen(journal.c_str(), "rb");
    if (!f) { std::fprintf(stderr, "cannot open journal %s\n", journal.c_str()); return 1; }
    exch::JournalHeader h;
    if (std::fread(&h, sizeof h, 1, f) != 1 || std::memcmp(h.magic, exch::kJournalMagic, 8) != 0) {
        std::fprintf(stderr, "bad journal header\n"); return 1;
    }
    auto sink = std::make_unique<ReplaySink>();
    if (!sink->cap.open(capture)) { std::fprintf(stderr, "cannot open %s\n", capture.c_str()); return 1; }
    sink->pb.reset(mold::Session::from(std::string(h.session, 10)), 1);
    exch::MatchingEngine<ReplaySink> eng(engine_symbols(cfg), engine_config(cfg), *sink);
    exch::JournalRec r; uint64_t events = 0;
    struct In {
        exch::MatchingEngine<ReplaySink>* e; uint32_t s; uint64_t ns;
        void on(const ouch::EnterOrder& m) { e->on_enter(s, m, ns); }
        void on(const ouch::CancelOrder& m) { e->on_cancel(s, m, ns); }
        void on(const ouch::ReplaceOrder& m) { e->on_replace(s, m, ns); }
    };
    while (std::fread(&r, sizeof r, 1, f) == 1) {
        ++events;
        sink->now = r.ns;
        switch (exch::JType(r.type)) {
            case exch::JType::StartOfDay: eng.start_of_day(r.ns); break;
            case exch::JType::EndOfDay: eng.end_of_day(r.ns); break;
            case exch::JType::SessionCreate: eng.add_session(std::string(reinterpret_cast<char*>(r.data), r.len)); break;
            case exch::JType::Ouch: { In in{&eng, r.session, r.ns}; ouch::decode_inbound(r.data, r.len, in); break; }
            case exch::JType::CancelAll: eng.cancel_all(r.session, char(r.data[0]), r.ns); break;
        }
    }
    sink->flush();
    std::fclose(f);
    std::printf("replayed %" PRIu64 " journal events -> %" PRIu64 " ITCH messages, %" PRIu64 " packets -> %s\n", events,
                sink->msgs, sink->cap.packets(), capture.c_str());
    for (uint16_t l = 1; l <= eng.symbols().size(); ++l)
        std::printf("hash %s %016" PRIx64 "\n", eng.symbols()[l - 1].stock.str().c_str(), eng.book_hash(l));
    return 0;
}

// ======================================================================================
// Live exchange
// ======================================================================================
class Exchange;

struct ExSink {
    Exchange* ex = nullptr;
    template <class M> void pub(const M& m);
    template <class M> void priv(uint32_t sid, const M& m);
};

struct Conn {
    enum Kind { Order, Snapshot } kind = Order;
    int fd = -1;
    std::unique_ptr<soup::FrameReader<65536>> fr = std::make_unique<soup::FrameReader<65536>>();
    net::OutBuf out;
    bool logged_in = false, close_after_flush = false, dead = false, epollout = false;
    int lsess = -1;
    uint64_t last_rx = 0, last_tx = 0;
    std::string peer;
};

struct LogicalSession {
    std::string user;
    uint32_t sid = 0;               // engine session id
    std::vector<uint8_t> store;     // sequenced OUCH messages back to back (for replay on reconnect)
    std::vector<uint32_t> offs;     // offs[i] = start of message seq i+1
    int conn_fd = -1;
    uint64_t logins = 0, replayed = 0;
    uint64_t count() const { return offs.size(); }
    void msg(uint64_t seq, const uint8_t*& p, size_t& n) const {
        size_t i = size_t(seq - 1);
        size_t end = i + 1 < offs.size() ? offs[i + 1] : store.size();
        p = store.data() + offs[i]; n = end - offs[i];
    }
};

class Exchange {
public:
    explicit Exchange(const Config& c)
        : cfg_(c), store_(uint64_t(c.get_int("retransmit_capacity", 2000000)), uint64_t(c.get_int("retransmit_arena_mb", 128)) << 20) {
        sink_.ex = this;
        engine_ = std::make_unique<exch::MatchingEngine<ExSink>>(engine_symbols(c), engine_config(c), sink_);
    }

    int run() {
        session_ = mold::Session::from(make_session_id(cfg_));
        password_ = cfg_.get_str("password", "pass");
        cancel_on_disconnect_ = cfg_.get_bool("cancel_on_disconnect", true);
        md_hb_ns_ = uint64_t(cfg_.get_int("md_heartbeat_ms", 250)) * 1000000ULL;
        soup_hb_ns_ = uint64_t(cfg_.get_int("soup_heartbeat_ms", 1000)) * 1000000ULL;
        soup_timeout_ns_ = uint64_t(cfg_.get_int("soup_timeout_ms", 3000)) * 1000000ULL;
        rr_max_ = uint16_t(cfg_.get_int("rerequest_max", 1000));
        rr_rate_ = uint64_t(cfg_.get_int("rerequest_rate", 20));
        rr_burst_ = uint64_t(cfg_.get_int("rerequest_burst", 50));
        max_outbuf_ = size_t(cfg_.get_int("max_session_outbuf", 4 << 20));
        duration_ns_ = uint64_t(cfg_.get_int("session_duration_s", 0)) * 1000000000ULL;
        spin_ = cfg_.get_bool("exchange_spin", false);
        eod_path_ = cfg_.get_str("eod_file", "run/exchange_eod.txt");
        eos_secs_ = uint64_t(cfg_.get_int("eos_seconds", 5));
        std::string iface = cfg_.get_str("md_iface", "127.0.0.1");

        pb_.reset(session_, 1);
        store_.reset(1);
        feed_.init(cfg_.get_list("md_feed", "239.192.1.1:30001"), iface, int(cfg_.get_int("md_ttl", 1)));

        ep_ = epoll_create1(0);
        order_lfd_ = net::tcp_listen(net::Addr::parse(cfg_.get_str("order_port", "127.0.0.1:30100")));
        snap_lfd_ = net::tcp_listen(net::Addr::parse(cfg_.get_str("snapshot_port", "127.0.0.1:30200")));
        auto rr = net::Addr::parse(cfg_.get_str("rerequest_port", "127.0.0.1:30300"));
        rr_fd_ = net::udp_bind(rr.ip(), rr.port());
        auto ctl = net::Addr::parse(cfg_.get_str("exchange_control", "127.0.0.1:30900"));
        ctl_fd_ = net::udp_bind(ctl.ip(), ctl.port());
        for (int fd : {order_lfd_, snap_lfd_, rr_fd_, ctl_fd_}) watch(fd, EPOLLIN);

        std::string jpath = cfg_.get_str("journal", "");
        if (!jpath.empty() && !journal_.open(jpath, session_.c)) std::fprintf(stderr, "WARNING: cannot open journal %s\n", jpath.c_str());
        setup_stats();

        std::fprintf(stderr, "exchange: session %s feed %s order %s snapshot %s rerequest %s control %s\n",
                     session_.str().c_str(), cfg_.get_str("md_feed", "239.192.1.1:30001").c_str(),
                     cfg_.get_str("order_port", "127.0.0.1:30100").c_str(), cfg_.get_str("snapshot_port", "127.0.0.1:30200").c_str(),
                     rr.str().c_str(), ctl.str().c_str());
        std::fprintf(stderr, "--- config used ---\n%s-------------------\n", cfg_.dump_used().c_str());

        uint64_t t = now_ns();
        journal_.write(exch::JType::StartOfDay, 0, t);
        engine_->start_of_day(t);
        start_mono_ = mono_ns();
        flush_feed();

        epoll_event evs[256];
        while (true) {
            int n = epoll_wait(ep_, evs, 256, spin_ ? 0 : 1);  // spin: never sleep (senders never pay a wake-up)
            for (int i = 0; i < n; ++i) handle(evs[i].data.fd, evs[i].events);
            flush_feed();      // DD-19: flush at end of burst
            flush_conns();
            if (!timers()) break;
        }
        journal_.close();
        std::fprintf(stderr, "exchange: exit. next_seq %" PRIu64 "\n", next_msg_seq());
        return 0;
    }

    // ---- called by the sink -------------------------------------------------------------
    void publish(const uint8_t* m, uint16_t len) {
        store_.append(next_msg_seq(), m, len);
        if (!pb_.try_append(m, len)) { flush_feed(); pb_.try_append(m, len); }
        ++msgs_out_;
    }
    void private_msg(uint32_t sid, const uint8_t* m, size_t len) {
        LogicalSession& ls = lsess_[sid];
        ls.offs.push_back(uint32_t(ls.store.size()));
        ls.store.insert(ls.store.end(), m, m + len);
        if (ls.conn_fd >= 0) {
            auto it = conns_.find(ls.conn_fd);
            if (it != conns_.end()) send_soup_seq(*it->second, m, len);
        }
    }

private:
    uint64_t now_ns() const { return WallClock::ns_since_midnight(); }
    uint64_t next_msg_seq() const { return pb_.next_seq() + pb_.count(); }

    void watch(int fd, uint32_t ev) {
        epoll_event e{}; e.events = ev; e.data.fd = fd;
        epoll_ctl(ep_, EPOLL_CTL_ADD, fd, &e);
    }
    void rewatch(int fd, uint32_t ev) {
        epoll_event e{}; e.events = ev; e.data.fd = fd;
        epoll_ctl(ep_, EPOLL_CTL_MOD, fd, &e);
    }

    void handle(int fd, uint32_t events) {
        if (fd == order_lfd_ || fd == snap_lfd_) return accept_conns(fd);
        if (fd == rr_fd_) return handle_rerequests();
        if (fd == ctl_fd_) return handle_control();
        auto it = conns_.find(fd);
        if (it == conns_.end()) return;
        Conn& c = *it->second;
        if (events & (EPOLLERR | EPOLLHUP)) { c.dead = true; return; }
        if (events & EPOLLIN) read_conn(c);
        if ((events & EPOLLOUT) && !c.dead) { if (!c.out.flush(c.fd)) c.dead = true; }
    }

    void accept_conns(int lfd) {
        while (true) {
            sockaddr_in a{}; socklen_t l = sizeof a;
            int fd = accept4(lfd, reinterpret_cast<sockaddr*>(&a), &l, SOCK_NONBLOCK);
            if (fd < 0) return;
            net::set_int_opt(fd, IPPROTO_TCP, TCP_NODELAY, 1);
            auto c = std::make_unique<Conn>();
            c->fd = fd; c->kind = lfd == order_lfd_ ? Conn::Order : Conn::Snapshot;
            c->last_rx = c->last_tx = mono_ns();
            net::Addr pa; pa.sa = a; c->peer = pa.str();
            watch(fd, EPOLLIN);
            conns_[fd] = std::move(c);
        }
    }

    struct PacketHandler {
        Exchange* ex; Conn* c;
        void on_packet(char type, const uint8_t* p, size_t n) { ex->on_soup(*c, type, p, n); }
    };
    void read_conn(Conn& c) {
        ssize_t n = recv(c.fd, c.fr->write_ptr(), c.fr->write_space(), 0);
        if (n == 0) { c.dead = true; return; }
        if (n < 0) { if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) c.dead = true; return; }
        c.fr->commit(size_t(n));
        c.last_rx = mono_ns();
        PacketHandler h{this, &c};
        if (!c.fr->process(h)) { ++protocol_errors_; c.dead = true; }
    }

    void on_soup(Conn& c, char type, const uint8_t* p, size_t n) {
        if (c.dead) return;
        if (!c.logged_in) {
            if (type != 'L') { c.dead = true; return; }
            soup::LoginRequest lr;
            if (!soup::decode_login(p, n, lr)) { c.dead = true; return; }
            return c.kind == Conn::Order ? login_order(c, lr) : login_snapshot(c, lr);
        }
        if (c.kind != Conn::Order) return;
        switch (type) {
            case 'U': on_ouch(c, p, n); break;
            case 'R': break;  // client heartbeat
            case 'O': c.close_after_flush = true; break;
            default: break;
        }
    }

    bool check_login(Conn& c, const soup::LoginRequest& lr) {
        std::string pass(load_alpha(reinterpret_cast<const uint8_t*>(lr.pass), 10));
        if (pass != password_) { reject_login(c, 'A'); return false; }
        mold::Session req; std::memcpy(req.c, lr.session, 10);
        if (!req.blank() && !(req == session_)) { reject_login(c, 'S'); return false; }
        return true;
    }
    void reject_login(Conn& c, char reason) {
        uint8_t b[8]; size_t k = soup::encode_login_rejected(b, reason);
        c.out.append(b, k); c.close_after_flush = true;
        ++login_rejects_;
    }

    void login_order(Conn& c, const soup::LoginRequest& lr) {
        if (!check_login(c, lr)) return;
        std::string user(load_alpha(reinterpret_cast<const uint8_t*>(lr.user), 6));
        auto it = users_.find(user);
        int li;
        if (it == users_.end()) {
            li = int(lsess_.size());
            lsess_.push_back({});
            lsess_.back().user = user;
            uint64_t t = now_ns();
            journal_.write(exch::JType::SessionCreate, uint32_t(li), t, reinterpret_cast<const uint8_t*>(user.data()), uint16_t(user.size()));
            lsess_.back().sid = engine_->add_session(user);
            users_[user] = li;
        } else li = it->second;
        LogicalSession& ls = lsess_[size_t(li)];
        if (ls.conn_fd >= 0) { reject_login(c, 'S'); return; }  // already connected elsewhere
        uint64_t total = ls.count();
        uint64_t next = lr.seq == 0 ? total + 1 : std::min<uint64_t>(std::max<uint64_t>(lr.seq, 1), total + 1);
        uint8_t b[64]; size_t k = soup::encode_login_accepted(b, session_.c, next);
        c.out.append(b, k);
        c.logged_in = true; c.lsess = li; ls.conn_fd = c.fd; ++ls.logins;
        for (uint64_t s = next; s <= total; ++s) {  // sequenced replay: you never miss a fill
            const uint8_t* m; size_t mn; ls.msg(s, m, mn);
            send_soup_seq(c, m, mn);
            ++ls.replayed; ++replayed_;
        }
        ++logins_;
        std::fprintf(stderr, "exchange: login %s from %s next_seq %" PRIu64 " (replayed %" PRIu64 ")\n", user.c_str(),
                     c.peer.c_str(), next, total >= next ? total - next + 1 : 0);
    }

    void login_snapshot(Conn& c, const soup::LoginRequest& lr) {
        if (!check_login(c, lr)) return;
        uint64_t t0 = mono_ns();
        uint8_t b[128];
        size_t k = soup::encode_login_accepted(b, session_.c, 1);
        c.out.append(b, k);
        c.logged_in = true;
        uint64_t now = now_ns(), orders = 0;
        auto& syms = engine_->symbols();
        for (size_t i = 0; i < syms.size(); ++i) {
            itch::StockDirectory r; r.locate = uint16_t(i + 1); r.ts = now; r.stock = syms[i].stock; r.round_lot = syms[i].round_lot;
            uint8_t m[64]; size_t mn = itch::encode(r, m); send_soup_seq(c, m, mn);
        }
        for (uint16_t l = 1; l <= syms.size(); ++l) {
            engine_->for_each_order(l, [&](const exch::Order& o) {
                itch::AddOrder a; a.locate = o.locate; a.ts = o.ts; a.ref = o.ref; a.side = o.side; a.shares = o.remaining;
                a.stock = syms[l - 1].stock; a.price = o.price;
                uint8_t m[64]; size_t mn = itch::encode(a, m); send_soup_seq(c, m, mn);
                ++orders;
            });
        }
        uint8_t g[32]; size_t gn = snap::encode_end(g, next_msg_seq());
        send_soup_seq(c, g, gn);
        k = soup::encode_simple(b, 'Z'); c.out.append(b, k);
        c.close_after_flush = true;
        ++snapshots_; snap_orders_last_ = orders; snap_us_last_ = (mono_ns() - t0) / 1000;
        std::fprintf(stderr, "exchange: snapshot to %s: %" PRIu64 " orders, next_seq %" PRIu64 ", built in %" PRIu64 " us\n",
                     c.peer.c_str(), orders, next_msg_seq(), snap_us_last_);
    }

    struct OuchIn {
        Exchange* ex; uint32_t sid; uint64_t ns;
        void on(const ouch::EnterOrder& m) { ex->engine_->on_enter(sid, m, ns); }
        void on(const ouch::CancelOrder& m) { ex->engine_->on_cancel(sid, m, ns); }
        void on(const ouch::ReplaceOrder& m) { ex->engine_->on_replace(sid, m, ns); }
    };
    void on_ouch(Conn& c, const uint8_t* p, size_t n) {
        uint64_t t = now_ns();
        uint32_t sid = lsess_[size_t(c.lsess)].sid;
        journal_.write(exch::JType::Ouch, sid, t, p, uint16_t(n));
        OuchIn in{this, sid, t};
        if (ouch::decode_inbound(p, n, in) == 0) ++bad_ouch_;
    }

    void send_soup_seq(Conn& c, const uint8_t* m, size_t n) {
        uint8_t b[soup::kMaxPayload + 3];
        size_t k = soup::encode_sequenced(b, m, n);
        c.out.append(b, k);
    }

    void flush_feed() {
        if (pb_.empty()) return;
        auto p = pb_.finish();
        feed_.send(p);
        ++packets_out_;
        last_feed_send_ = mono_ns();
    }

    void flush_conns() {
        for (auto& [fd, cp] : conns_) {
            Conn& c = *cp;
            if (c.dead) continue;
            if (c.out.pending()) {
                if (!c.out.flush(c.fd)) { c.dead = true; continue; }
                c.last_tx = mono_ns();
                if (c.out.pending() > max_outbuf_) { ++slow_consumer_kicks_; c.dead = true; continue; }  // slow consumer
            }
            bool want_out = c.out.pending() > 0;
            if (want_out != c.epollout) { rewatch(c.fd, uint32_t(EPOLLIN) | (want_out ? uint32_t(EPOLLOUT) : 0u)); c.epollout = want_out; }
            if (c.close_after_flush && !c.out.pending()) c.dead = true;
        }
    }

    void handle_rerequests() {
        uint8_t buf[256];
        while (true) {
            sockaddr_in from{}; socklen_t fl = sizeof from;
            ssize_t n = recvfrom(rr_fd_, buf, sizeof buf, 0, reinterpret_cast<sockaddr*>(&from), &fl);
            if (n < 0) return;
            mold::Request rq;
            if (!mold::decode(buf, size_t(n), rq) || !(rq.session == session_)) { ++rr_bad_; continue; }
            ++rerequests_;
            net::Addr fa; fa.sa = from;
            uint64_t now = mono_ns();
            auto [bit, fresh] = rr_buckets_.try_emplace(fa.key());
            TokenBucket& tb = bit->second;
            if (fresh) tb.init(rr_rate_, rr_burst_, now);
            if (!tb.try_take(now)) { ++rr_rate_limited_; continue; }  // DD-21
            uint16_t count = rq.count > rr_max_ ? rr_max_ : rq.count;
            if (count == 0) continue;
            if (rq.seq < store_.oldest_seq()) { ++rr_out_of_window_; continue; }  // DD-20: silence
            uint64_t end = std::min<uint64_t>(rq.seq + count, store_.next_seq());
            if (rq.seq >= end) continue;
            rb_.reset(session_, rq.seq);
            for (uint64_t s = rq.seq; s < end; ++s) {
                uint16_t ml; const uint8_t* m = store_.get(s, ml);
                if (!m) break;
                if (!rb_.try_append(m, ml)) {
                    auto p = rb_.finish(); sendto(rr_fd_, p.data(), p.size(), 0, fa.ptr(), sizeof fa.sa);
                    rb_.try_append(m, ml);
                }
                ++rr_msgs_;
            }
            if (!rb_.empty()) { auto p = rb_.finish(); sendto(rr_fd_, p.data(), p.size(), 0, fa.ptr(), sizeof fa.sa); }
        }
    }

    std::string hashes_text() {
        std::ostringstream o;
        o << "session " << session_.str() << "\nnext_seq " << next_msg_seq() << "\n";
        auto& syms = engine_->symbols();
        for (uint16_t l = 1; l <= syms.size(); ++l) {
            char b[64]; std::snprintf(b, sizeof b, "%016" PRIx64, engine_->book_hash(l));
            o << "hash " << syms[l - 1].stock.str() << " " << b << "\n";
        }
        return o.str();
    }
    std::string positions_text(const std::string& user) {
        std::ostringstream o;
        auto it = users_.find(user);
        if (it == users_.end()) return "pos " + user + " unknown\n";
        auto& s = engine_->session(lsess_[size_t(it->second)].sid);
        auto& syms = engine_->symbols();
        o << "pos " << user;
        for (uint16_t l = 1; l <= syms.size(); ++l) o << " " << syms[l - 1].stock.str() << " " << s.position[l];
        o << "\n";
        return o.str();
    }
    std::string eod_text() {
        std::string s = hashes_text();
        for (auto& ls : lsess_) s += positions_text(ls.user);
        return s;
    }

    void handle_control() {
        char buf[512];
        while (true) {
            sockaddr_in from{}; socklen_t fl = sizeof from;
            ssize_t n = recvfrom(ctl_fd_, buf, sizeof buf - 1, 0, reinterpret_cast<sockaddr*>(&from), &fl);
            if (n < 0) return;
            buf[n] = 0;
            std::istringstream in(buf);
            std::string cmd, arg; in >> cmd >> arg;
            std::string reply;
            if (cmd == "status") {
                std::ostringstream o;
                o << "session " << session_.str() << " next_seq " << next_msg_seq() << " orders_in " << engine_->stats().orders_in
                  << " fills " << engine_->stats().fills << " resting " << engine_->resting_orders() << " sessions " << lsess_.size()
                  << " rerequests " << rerequests_ << " snapshots " << snapshots_ << "\n";
                reply = o.str();
            } else if (cmd == "hashes") reply = hashes_text();
            else if (cmd == "positions") reply = positions_text(arg);
            else if (cmd == "eod") reply = eod_text();
            else if (cmd == "cancel-all") {
                auto it = users_.find(arg);
                if (it == users_.end()) reply = "unknown user\n";
                else {
                    uint32_t sid = lsess_[size_t(it->second)].sid; uint64_t t = now_ns();
                    uint8_t r = 'S'; journal_.write(exch::JType::CancelAll, sid, t, &r, 1);
                    engine_->cancel_all(sid, 'S', t); reply = "ok\n";
                }
            } else if (cmd == "end") { request_end(); reply = "ending\n"; }
            else if (cmd == "book") {
                std::ostringstream o;
                uint16_t l = engine_->locate_of(itch::Stock::from(arg));
                if (!l) o << "unknown symbol\n";
                else engine_->for_each_level(l, [&](char side, uint32_t px, uint64_t sh, uint32_t cnt) {
                    o << side << " " << itch::price_str(px) << " " << sh << " (" << cnt << ")\n";
                });
                reply = o.str();
            } else reply = "commands: status hashes positions <user> eod cancel-all <user> end book <sym>\n";
            if (reply.size() > 60000) reply.resize(60000);
            sendto(ctl_fd_, reply.data(), reply.size(), 0, reinterpret_cast<sockaddr*>(&from), fl);
        }
    }

    void request_end() {
        if (ending_) return;
        ending_ = true;
        uint64_t t = now_ns();
        journal_.write(exch::JType::EndOfDay, 0, t);
        engine_->end_of_day(t);
        flush_feed();
        end_mono_ = mono_ns();
        eos_sent_ = 0;
        if (std::FILE* f = std::fopen(eod_path_.c_str(), "w")) { std::fputs(eod_text().c_str(), f); std::fclose(f); }
        std::fprintf(stderr, "exchange: end of day, next_seq %" PRIu64 "; eod -> %s\n", next_msg_seq(), eod_path_.c_str());
    }

    // Returns false when it is time to exit.
    bool timers() {
        uint64_t now = mono_ns();
        int sig = g_signals.load();
        if (sig >= 2) return false;                 // second Ctrl-C: exit now
        if (sig == 1 && !ending_) request_end();
        if (duration_ns_ && !ending_ && now - start_mono_ >= duration_ns_) request_end();

        if (ending_) {  // end-of-session packets once per second for eos_seconds, then exit
            if (now >= end_mono_ + eos_sent_ * 1000000000ULL) {
                if (eos_sent_ >= eos_secs_) return false;
                auto p = pb_.end_of_session(); feed_.send(p); ++eos_sent_; last_feed_send_ = now;
            }
        } else if (now - last_feed_send_ >= md_hb_ns_) {
            auto p = pb_.heartbeat(); feed_.send(p); ++heartbeats_; last_feed_send_ = now;
        }

        // SoupBinTCP heartbeats and dead-link detection.
        for (auto& [fd, cp] : conns_) {
            Conn& c = *cp;
            if (c.dead) continue;
            if (now - c.last_rx >= soup_timeout_ns_) { ++timeouts_; c.dead = true; continue; }
            if (c.logged_in && c.kind == Conn::Order && now - c.last_tx >= soup_hb_ns_ && !c.out.pending()) {
                uint8_t b[4]; size_t k = soup::encode_simple(b, 'H'); c.out.append(b, k); c.last_tx = now;
            }
        }
        // Reap dead connections (cancel-on-disconnect, DD-41).
        for (auto it = conns_.begin(); it != conns_.end();) {
            Conn& c = *it->second;
            if (!c.dead) { ++it; continue; }
            if (c.kind == Conn::Order && c.lsess >= 0) {
                LogicalSession& ls = lsess_[size_t(c.lsess)];
                if (ls.conn_fd == c.fd) ls.conn_fd = -1;
                std::fprintf(stderr, "exchange: %s disconnected\n", ls.user.c_str());
                if (cancel_on_disconnect_ && !ending_) {
                    uint64_t t = now_ns(); uint8_t r = 'D';
                    journal_.write(exch::JType::CancelAll, ls.sid, t, &r, 1);
                    engine_->cancel_all(ls.sid, 'D', t);
                }
            }
            epoll_ctl(ep_, EPOLL_CTL_DEL, c.fd, nullptr);
            close(c.fd);
            it = conns_.erase(it);
        }
        if (now - last_stats_ >= 250000000ULL) { publish_stats(); last_stats_ = now; }
        return true;
    }

    void setup_stats() {
        const char* names[] = {"session_lo", "session_hi", "next_seq", "orders_in", "cancels_in", "replaces_in", "rejects",
                               "fills", "msgs_out", "packets_out", "heartbeats", "rerequests", "rerequest_msgs",
                               "rerequest_out_of_window", "rerequest_rate_limited", "snapshots", "snapshot_orders_last",
                               "snapshot_us_last", "sessions_connected", "resting_orders", "ending", "updated_ns",
                               "replayed", "logins", "journal_records", "journal_stalls", "slow_consumer_kicks", "timeouts"};
        for (auto* n : names) stats_.add(n);
        if (!stats_.open(cfg_.get_str("stats_shm", "ttt_exchange"))) std::fprintf(stderr, "WARNING: stats shm unavailable\n");
    }
    void publish_stats() {
        int i = 0;
        stats_.set_str(i++, session_.c, 8); stats_.set_str(i++, session_.c + 8, 2);
        auto& st = engine_->stats();
        uint64_t connected = 0; for (auto& ls : lsess_) connected += ls.conn_fd >= 0;
        uint64_t vals[] = {next_msg_seq(), st.orders_in, st.cancels_in, st.replaces_in, st.rejects, st.fills, msgs_out_,
                           packets_out_, heartbeats_, rerequests_, rr_msgs_, rr_out_of_window_, rr_rate_limited_, snapshots_,
                           snap_orders_last_, snap_us_last_, connected, engine_->resting_orders(), ending_ ? 1u : 0u,
                           realtime_ns(), replayed_, logins_, journal_.written(), journal_.stalls(), slow_consumer_kicks_, timeouts_};
        for (uint64_t v : vals) stats_.set(i++, v);
        stats_.publish();
    }

    const Config& cfg_;
    ExSink sink_;
    std::unique_ptr<exch::MatchingEngine<ExSink>> engine_;
    exch::RetransmitStore store_;
    mold::PacketBuilder pb_, rb_;
    mold::Session session_{};
    net::FeedSender feed_;
    exch::JournalWriter journal_;
    StatsWriter stats_;
    int ep_ = -1, order_lfd_ = -1, snap_lfd_ = -1, rr_fd_ = -1, ctl_fd_ = -1;
    std::unordered_map<int, std::unique_ptr<Conn>> conns_;
    std::vector<LogicalSession> lsess_;
    std::unordered_map<std::string, int> users_;
    std::unordered_map<uint64_t, TokenBucket> rr_buckets_;
    std::string password_, eod_path_;
    bool cancel_on_disconnect_ = true, ending_ = false, spin_ = false;
    uint64_t md_hb_ns_ = 0, soup_hb_ns_ = 0, soup_timeout_ns_ = 0, rr_rate_ = 20, rr_burst_ = 50, duration_ns_ = 0;
    uint16_t rr_max_ = 1000;
    size_t max_outbuf_ = 4 << 20;
    uint64_t last_feed_send_ = 0, last_stats_ = 0, start_mono_ = 0, end_mono_ = 0, eos_sent_ = 0, eos_secs_ = 5;
    uint64_t msgs_out_ = 0, packets_out_ = 0, heartbeats_ = 0, rerequests_ = 0, rr_msgs_ = 0, rr_out_of_window_ = 0,
             rr_rate_limited_ = 0, rr_bad_ = 0, snapshots_ = 0, snap_orders_last_ = 0, snap_us_last_ = 0, replayed_ = 0,
             logins_ = 0, login_rejects_ = 0, protocol_errors_ = 0, bad_ouch_ = 0, slow_consumer_kicks_ = 0, timeouts_ = 0;

    friend struct ExSink;
    friend struct OuchIn;
};

template <class M> void ExSink::pub(const M& m) {
    uint8_t b[64]; size_t n = itch::encode(m, b); ex->publish(b, uint16_t(n));
}
template <class M> void ExSink::priv(uint32_t sid, const M& m) {
    uint8_t b[ouch::kMaxLen]; size_t n = ouch::encode(m, b); ex->private_msg(sid, b, n);
}

int main(int argc, char** argv) {
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    std::vector<std::string> rest;
    Config cfg = config_from_args(argc, argv, &rest);
    std::string replay, capture;
    for (size_t i = 0; i < rest.size(); ++i) {
        if (rest[i] == "--replay" && i + 1 < rest.size()) replay = rest[++i];
        else if (rest[i] == "--capture" && i + 1 < rest.size()) capture = rest[++i];
    }
    if (!replay.empty()) return run_replay(cfg, replay, capture.empty() ? "replay.cap" : capture);
    auto ex = std::make_unique<Exchange>(cfg);
    return ex->run();
}
