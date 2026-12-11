// Agent simulator (Stage 4): the fake market.
//  * Hidden fair value per symbol: correlated random walk dV_i = beta_i dM + sigma_i dW_i,
//    updated every 1 ms, with weak mean reversion and occasional jumps (DD-24).
//  * Five agent types with Poisson arrivals and their own seeded RNG (seed*1000 + id).
//  * Every agent is a real SoupBinTCP/OUCH-lite client of the exchange (DD-25), and the agents
//    read the clean multicast feed through the client's own feed handler + book builder.
//  * A global intensity multiplier scales every arrival rate (config and control port).
// Determinism: guaranteed only in replay mode (Stage 9), not here (network timing varies).
#include <signal.h>

#include <atomic>
#include <cinttypes>
#include <cmath>
#include <cstdio>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include "client/book_builder.h"
#include "client/feed_handler.h"
#include "client/soup_client.h"
#include "common/clock.h"
#include "common/config.h"
#include "common/rng.h"
#include "common/symbols.h"
#include "protocol/ouch_lite.h"

using namespace ttt;
using namespace ttt::client;

static std::atomic<bool> g_stop{false};
static void on_sig(int) { g_stop = true; }

// ---------------------------------------------------------------------------------------
// Clean-feed view of the market (single-threaded Out for the FeedHandler).
struct MarketView {
    BookBuilder books{64, 1 << 20, 4096};
    FeedState state = FeedState::Init;
    bool stale = false;
    uint64_t msgs = 0;
    struct Apply {
        BookBuilder* b;
        void on(const itch::AddOrder& m) { b->add(m.locate, m.ref, m.side, m.price, m.shares); }
        void on(const itch::OrderExecuted& m) { b->reduce(m.ref, m.shares); }
        void on(const itch::OrderCancel& m) { b->reduce(m.ref, m.shares); }
        void on(const itch::OrderDelete& m) { b->del(m.ref); }
        void on(const itch::OrderReplace& m) { b->replace(m.orig_ref, m.new_ref, m.shares, m.price); }
    };
    void on_md(uint64_t, const uint8_t* m, uint16_t len, bool, const PacketCtx&) { Apply a{&books}; itch::decode(m, len, a); ++msgs; }
    void on_reset() { books.clear(); }
    void on_state(FeedState s, bool st) { state = s; stale = st; }
    void on_recovered(uint64_t) {}
    void on_snapshot_done(uint64_t, uint64_t, uint64_t) {}
    bool live() const { return state == FeedState::Live; }
};

// ---------------------------------------------------------------------------------------
enum class AType { MarketMaker, Noise, Momentum, Informed, Whale };
static const char* type_name(AType t) {
    switch (t) { case AType::MarketMaker: return "mm"; case AType::Noise: return "noise"; case AType::Momentum: return "momentum";
                 case AType::Informed: return "informed"; case AType::Whale: return "whale"; }
    return "?";
}

struct AOrder { uint16_t loc; char side; uint32_t price; uint32_t remaining; uint64_t expire_ns; bool live; };

struct Quote { ouch::Token live{}; ouch::Token pending{}; bool has_live = false, has_pending = false; uint32_t price = 0, qty = 0; };

struct Sim;

struct Agent {
    int id = 0;
    AType type = AType::Noise;
    Rng rng;
    double rate = 1.0;           // actions per second at intensity 1
    uint64_t next_action = 0;
    SoupClient soup;
    uint64_t token_ctr = 0;
    std::unordered_map<ouch::Token, AOrder, ouch::TokenHash> orders;
    std::vector<int64_t> pos;
    // market maker state
    std::vector<Quote> bidq, askq;
    double half_ticks = 2, skew_per_share = 0.01, est_noise = 0.5;
    std::vector<double> last_mid;
    Sim* sim = nullptr;
    uint64_t sent = 0, fills = 0, rejects = 0;

    // SoupClient handler
    void on_logged_in(uint64_t) {}
    void on_disconnected() { orders.clear(); for (auto& q : bidq) q = Quote{}; for (auto& q : askq) q = Quote{}; }
    void on_login_rejected(char) {}
    void on_end_of_session() {}
    void on_sequenced(uint64_t, const uint8_t* p, size_t n);
    // OUCH outbound handlers
    void on(const ouch::Accepted& m);
    void on(const ouch::Replaced& m);
    void on(const ouch::Executed& m);
    void on(const ouch::Canceled& m);
    void on(const ouch::Rejected& m);

    ouch::Token new_token() {
        static const char* b36 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
        char t[15]; t[0] = 'G'; t[1] = b36[(id / 36) % 36]; t[2] = b36[id % 36];
        uint64_t c = ++token_ctr;
        for (int i = 13; i >= 3; --i) { t[i] = b36[c % 36]; c /= 36; }
        t[14] = 0;
        return ouch::Token::from(std::string_view(t, 14));
    }
};

struct Sim {
    Config cfg;
    std::vector<SymbolDef> syms;
    std::vector<double> fair, fair0, beta, sigma;  // ticks
    std::vector<std::unique_ptr<Agent>> agents;
    Rng world{1};
    double intensity = 1.0;
    bool paused = false;
    double market_sigma_bp = 0.15, vol_bp = 0.2, jump_per_s = 0.02, jump_ticks = 8, mean_rev = 2e-6;
    uint64_t last_fair_ns = 0;
    MarketView view;
    std::unique_ptr<FeedHandler<MarketView>> feed;

    uint16_t nsym() const { return uint16_t(syms.size()); }
    int64_t tick_of(uint32_t px) const { return int64_t(px / 100); }

    // Best bid/ask in ticks from the feed; fall back to fair value when a side is empty.
    void top_ticks(uint16_t loc, int64_t& bid, int64_t& ask, uint64_t& bq, uint64_t& aq) const {
        Top t = view.books.top(loc);
        double f = fair[loc - 1];
        bid = t.bid ? tick_of(t.bid) : int64_t(std::floor(f)) - 1;
        ask = t.ask ? tick_of(t.ask) : int64_t(std::ceil(f)) + 1;
        bq = t.bid_qty; aq = t.ask_qty;
        if (bid >= ask) { bid = ask - 1; }
    }

    void send_enter(Agent& a, uint16_t loc, char side, int64_t px_ticks, uint32_t qty, bool ioc, uint64_t life_ns, Quote* q = nullptr) {
        if (px_ticks < 1) px_ticks = 1;
        ouch::EnterOrder e; e.token = a.new_token(); e.side = side; e.shares = qty; e.stock = itch::Stock::from(syms[loc - 1].name);
        e.price = uint32_t(px_ticks * 100); e.tif = ioc ? ouch::kTifIoc : ouch::kTifDay;
        uint8_t b[64]; size_t n = ouch::encode(e, b);
        if (!a.soup.send_unsequenced(b, n)) return;
        a.orders[e.token] = AOrder{loc, side, e.price, qty, life_ns ? mono_ns() + life_ns : 0, false};
        if (q) { q->pending = e.token; q->has_pending = true; q->price = e.price; q->qty = qty; }
        ++a.sent; ++orders_sent;
    }
    void send_cancel(Agent& a, const ouch::Token& t) {
        ouch::CancelOrder c; c.token = t; c.shares = 0;
        uint8_t b[32]; size_t n = ouch::encode(c, b);
        if (a.soup.send_unsequenced(b, n)) { ++a.sent; ++cancels_sent; }
    }
    void send_replace(Agent& a, Quote& q, int64_t px_ticks, uint32_t qty) {
        ouch::ReplaceOrder r; r.existing = q.live; r.replacement = a.new_token(); r.shares = qty; r.price = uint32_t(px_ticks * 100);
        uint8_t b[64]; size_t n = ouch::encode(r, b);
        if (!a.soup.send_unsequenced(b, n)) return;
        q.pending = r.replacement; q.has_pending = true; q.price = r.price; q.qty = qty;
        ++a.sent; ++replaces_sent;
    }

    // ---- behaviours --------------------------------------------------------------------
    void act(Agent& a, uint64_t now) {
        switch (a.type) {
            case AType::MarketMaker: act_mm(a); break;
            case AType::Noise: act_noise(a, now); break;
            case AType::Momentum: act_momentum(a); break;
            case AType::Informed: act_informed(a); break;
            case AType::Whale: act_whale(a); break;
        }
    }
    void act_mm(Agent& a) {
        uint16_t loc = uint16_t(1 + a.rng.below(nsym()));
        size_t i = loc - 1;
        double est = fair[i] + a.rng.normal() * a.est_noise - double(a.pos[loc]) * a.skew_per_share;
        int64_t bid = int64_t(std::floor(est - a.half_ticks)), ask = int64_t(std::ceil(est + a.half_ticks));
        if (ask <= bid) ask = bid + 1;
        uint32_t size = uint32_t(100 * a.rng.range(1, 5));
        auto requote = [&](Quote& q, char side, int64_t px) {
            if (q.has_pending) return;  // wait for the exchange's ack
            if (!q.has_live) { send_enter(a, loc, side, px, size, false, 0, &q); return; }
            if (int64_t(q.price / 100) != px) send_replace(a, q, px, q.qty ? q.qty : size);
        };
        // Don't quote a side if the inventory is already large on it.
        if (a.pos[loc] < 3000) requote(a.bidq[i], 'B', bid);
        if (a.pos[loc] > -3000) requote(a.askq[i], 'S', ask);
    }
    void act_noise(Agent& a, uint64_t now) {
        // Expire old resting orders first (keeps the book from growing without bound).
        for (auto& [tok, o] : a.orders)
            if (o.live && o.expire_ns && now >= o.expire_ns) { send_cancel(a, tok); o.expire_ns = 0; }
        uint16_t loc = uint16_t(1 + a.rng.below(nsym()));
        int64_t bid, ask; uint64_t bq, aq; top_ticks(loc, bid, ask, bq, aq);
        char side = a.rng.chance(0.5) ? 'B' : 'S';
        uint32_t qty = uint32_t(100 * a.rng.range(1, 3));
        if (a.rng.chance(0.35)) {  // marketable IOC
            send_enter(a, loc, side, side == 'B' ? ask : bid, qty, true, 0);
        } else {                    // passive limit near the touch
            int64_t off = int64_t(a.rng.below(6));
            int64_t px = side == 'B' ? bid - off : ask + off;
            send_enter(a, loc, side, px, qty, false, uint64_t(a.rng.exponential(1.0 / 3.0) * 1e9) + 200000000ULL);
        }
    }
    void act_momentum(Agent& a) {
        uint16_t loc = uint16_t(1 + a.rng.below(nsym()));
        int64_t bid, ask; uint64_t bq, aq; top_ticks(loc, bid, ask, bq, aq);
        double mid = double(bid + ask) / 2.0;
        double& last = a.last_mid[loc - 1];
        if (last > 0) {
            uint32_t qty = uint32_t(100 * a.rng.range(1, 2));
            if (mid - last >= 2) send_enter(a, loc, 'B', ask, qty, true, 0);
            else if (last - mid >= 2) send_enter(a, loc, 'S', bid, qty, true, 0);
        }
        last = mid;
    }
    void act_informed(Agent& a) {
        uint16_t loc = uint16_t(1 + a.rng.below(nsym()));
        int64_t bid, ask; uint64_t bq, aq; top_ticks(loc, bid, ask, bq, aq);
        double f = fair[loc - 1] + a.rng.normal() * 0.3;
        if (double(ask) < f - 2 && aq) send_enter(a, loc, 'B', ask, uint32_t(std::min<uint64_t>(aq, 500) / 100 * 100 + 100), true, 0);
        else if (double(bid) > f + 2 && bq) send_enter(a, loc, 'S', bid, uint32_t(std::min<uint64_t>(bq, 500) / 100 * 100 + 100), true, 0);
    }
    void act_whale(Agent& a) {
        uint16_t loc = uint16_t(1 + a.rng.below(nsym()));
        int64_t bid, ask; uint64_t bq, aq; top_ticks(loc, bid, ask, bq, aq);
        char side = a.rng.chance(0.5) ? 'B' : 'S';
        uint32_t qty = uint32_t(100 * a.rng.range(20, 50));
        send_enter(a, loc, side, side == 'B' ? ask + 5 : bid - 5, qty, true, 0);  // sweeps several levels
    }

    // ---- fair value ----------------------------------------------------------------------
    void step_fair(uint64_t now) {
        if (!last_fair_ns) { last_fair_ns = now; return; }
        int steps = 0;
        while (now - last_fair_ns >= 1000000 && steps < 1000) {
            last_fair_ns += 1000000; ++steps;
            double dm = world.normal() * market_sigma_bp;
            for (size_t i = 0; i < fair.size(); ++i) {
                double bp = fair0[i] / 10000.0;  // 1 bp in ticks
                double d = beta[i] * dm * bp + world.normal() * sigma[i] * bp - mean_rev * (fair[i] - fair0[i]);
                if (world.chance(jump_per_s / 1000.0)) d += (world.chance(0.5) ? 1 : -1) * jump_ticks;
                fair[i] = std::max(1.0, fair[i] + d);
            }
        }
        if (steps == 1000) last_fair_ns = now;
    }

    uint64_t orders_sent = 0, cancels_sent = 0, replaces_sent = 0, fills = 0, rejects = 0;
};

void Agent::on_sequenced(uint64_t, const uint8_t* p, size_t n) { ouch::decode_outbound(p, n, *this); }
void Agent::on(const ouch::Accepted& m) {
    auto it = orders.find(m.token);
    if (it != orders.end()) { it->second.live = true; if (m.tif == ouch::kTifIoc) it->second.expire_ns = 0; }
    for (auto* qs : {&bidq, &askq})
        for (auto& q : *qs) if (q.has_pending && q.pending == m.token) { q.live = m.token; q.has_live = true; q.has_pending = false; }
}
void Agent::on(const ouch::Replaced& m) {
    auto it = orders.find(m.previous);
    if (it != orders.end()) {
        AOrder o = it->second; orders.erase(it);
        o.price = m.price; o.remaining = m.shares; o.live = true;
        orders[m.token] = o;
    }
    for (auto* qs : {&bidq, &askq})
        for (auto& q : *qs)
            if (q.has_pending && q.pending == m.token) { q.live = m.token; q.has_live = true; q.has_pending = false; q.qty = m.shares; }
}
void Agent::on(const ouch::Executed& m) {
    ++fills; ++sim->fills;
    auto it = orders.find(m.token);
    if (it == orders.end()) return;
    AOrder& o = it->second;
    pos[o.loc] += o.side == 'B' ? int64_t(m.shares) : -int64_t(m.shares);
    o.remaining = o.remaining > m.shares ? o.remaining - m.shares : 0;
    if (o.remaining == 0) {
        for (auto* qs : {&bidq, &askq}) for (auto& q : *qs) if (q.has_live && q.live == m.token) q.has_live = false;
        orders.erase(it);
    }
}
void Agent::on(const ouch::Canceled& m) {
    auto it = orders.find(m.token);
    if (it == orders.end()) return;
    it->second.remaining = it->second.remaining > m.decrement ? it->second.remaining - m.decrement : 0;
    if (it->second.remaining == 0) {
        for (auto* qs : {&bidq, &askq}) for (auto& q : *qs) if (q.has_live && q.live == m.token) q.has_live = false;
        orders.erase(it);
    }
}
void Agent::on(const ouch::Rejected& m) {
    ++rejects; ++sim->rejects;
    orders.erase(m.token);
    for (auto* qs : {&bidq, &askq})
        for (auto& q : *qs) if (q.has_pending && q.pending == m.token) q.has_pending = false;  // replace rejected: old order stays
}

int main(int argc, char** argv) {
    signal(SIGINT, on_sig); signal(SIGTERM, on_sig); signal(SIGPIPE, SIG_IGN);
    auto sim = std::make_unique<Sim>();
    sim->cfg = config_from_args(argc, argv);
    Config& cfg = sim->cfg;
    sim->syms = load_symbols(cfg);
    uint64_t seed = uint64_t(cfg.get_int("agent_seed", 42));
    sim->world.reseed(seed);
    sim->intensity = cfg.get_double("agent_intensity", 1.0);
    sim->vol_bp = cfg.get_double("agent_vol_bp", 0.2);
    sim->market_sigma_bp = cfg.get_double("agent_market_vol_bp", 0.15);
    sim->jump_per_s = cfg.get_double("agent_jump_per_s", 0.02);
    sim->jump_ticks = cfg.get_double("agent_jump_ticks", 8);
    for (auto& s : sim->syms) {
        double t = double(s.price) / 100.0;
        sim->fair.push_back(t); sim->fair0.push_back(t);
        sim->beta.push_back(0.5 + sim->world.uniform());
        sim->sigma.push_back(sim->vol_bp * (0.7 + 0.6 * sim->world.uniform()));
    }

    FeedConfig fc;
    fc.feed = cfg.get_str("agent_feed", cfg.get_str("md_feed", "239.192.1.1:30001"));
    fc.iface = cfg.get_str("md_iface", "127.0.0.1");
    fc.rerequest = cfg.get_str("rerequest_port", "127.0.0.1:30300");
    fc.snapshot = cfg.get_str("snapshot_port", "127.0.0.1:30200");
    fc.user = "AGSNAP"; fc.password = cfg.get_str("password", "pass");
    sim->feed = std::make_unique<FeedHandler<MarketView>>(sim->view, fc);
    sim->feed->open();

    struct Spec { AType t; const char* key; int def; double rate; };
    Spec specs[] = {{AType::MarketMaker, "agent_market_makers", 4, 400.0}, {AType::Noise, "agent_noise", 30, 40.0},
                    {AType::Momentum, "agent_momentum", 8, 20.0}, {AType::Informed, "agent_informed", 4, 50.0},
                    {AType::Whale, "agent_whales", 1, 0.2}};
    int id = 0;
    for (auto& sp : specs) {
        int n = int(cfg.get_int(sp.key, sp.def));
        for (int k = 0; k < n; ++k) {
            auto a = std::make_unique<Agent>();
            a->id = ++id; a->type = sp.t; a->rng.reseed(seed * 1000 + uint64_t(a->id)); a->rate = sp.rate; a->sim = sim.get();
            a->pos.assign(sim->nsym() + 1, 0);
            a->bidq.assign(sim->nsym(), Quote{}); a->askq.assign(sim->nsym(), Quote{});
            a->last_mid.assign(sim->nsym(), 0.0);
            a->half_ticks = 1 + a->rng.below(3); a->skew_per_share = 0.004 + 0.004 * a->rng.uniform();
            char user[8]; std::snprintf(user, sizeof user, "AG%04d", a->id);
            SoupClientConfig sc; sc.server = cfg.get_str("order_port", "127.0.0.1:30100"); sc.user = user;
            sc.password = cfg.get_str("password", "pass"); sc.first_login_seq = 0;
            a->soup.init(sc);
            sim->agents.push_back(std::move(a));
        }
    }
    auto ca = net::Addr::parse(cfg.get_str("agent_control", "127.0.0.1:30902"));
    int cfd = net::udp_bind(ca.ip(), ca.port());
    std::fprintf(stderr, "agent_sim: %zu agents, seed %" PRIu64 ", intensity %.2f, feed %s\n", sim->agents.size(), seed,
                 sim->intensity, fc.feed.c_str());

    uint64_t last_report = mono_ns(), last_orders = 0;
    double measured_rate = 0;
    while (!g_stop) {
        uint64_t now = mono_ns();
        int work = sim->feed->poll(now);
        sim->step_fair(now);
        for (auto& ap : sim->agents) {
            Agent& a = *ap;
            a.soup.poll(now, a);
            if (!a.soup.logged_in() || sim->paused) continue;
            if (!a.next_action) a.next_action = now + uint64_t(a.rng.exponential(a.rate * sim->intensity) * 1e9);
            int guard = 0;
            while (now >= a.next_action && guard++ < 50) {
                if (sim->view.live() || a.type == AType::MarketMaker) sim->act(a, now);
                a.next_action += uint64_t(a.rng.exponential(std::max(1e-6, a.rate * sim->intensity)) * 1e9) + 1;
            }
            if (guard >= 50) a.next_action = now;  // can't keep up: don't build an infinite backlog
            a.soup.flush();
        }
        // control port
        char cb[256]; sockaddr_in from{}; socklen_t fl = sizeof from;
        ssize_t n = recvfrom(cfd, cb, sizeof cb - 1, MSG_DONTWAIT, reinterpret_cast<sockaddr*>(&from), &fl);
        if (n > 0) {
            cb[n] = 0; std::istringstream is(cb); std::string cmd; is >> cmd; std::ostringstream rep;
            if (cmd == "intensity") { is >> sim->intensity; rep << "intensity " << sim->intensity; }
            else if (cmd == "pause") { sim->paused = true; rep << "paused"; }
            else if (cmd == "resume") { sim->paused = false; rep << "resumed"; }
            else if (cmd == "status") {
                int logged = 0; for (auto& a : sim->agents) logged += a->soup.logged_in();
                rep << "agents " << sim->agents.size() << " logged_in " << logged << " feed " << to_string(sim->view.state)
                    << " orders " << sim->orders_sent << " cancels " << sim->cancels_sent << " replaces " << sim->replaces_sent
                    << " fills " << sim->fills << " rejects " << sim->rejects << " rate " << int64_t(measured_rate) << "/s intensity " << sim->intensity;
                for (size_t i = 0; i < sim->syms.size(); ++i) {
                    Top t = sim->view.books.top(uint16_t(i + 1));
                    rep << "\n  " << sim->syms[i].name << " fair " << sim->fair[i] / 100.0 << " bid " << itch::price_str(t.bid) << " ask "
                        << itch::price_str(t.ask) << " spread_ticks " << (t.bid && t.ask ? (int64_t(t.ask) - int64_t(t.bid)) / 100 : -1);
                }
            } else rep << "commands: intensity x | pause | resume | status";
            rep << "\n"; std::string r = rep.str();
            sendto(cfd, r.data(), r.size(), 0, reinterpret_cast<sockaddr*>(&from), fl);
        }
        if (now - last_report >= 1000000000ULL) {
            uint64_t tot = sim->orders_sent + sim->cancels_sent + sim->replaces_sent;
            measured_rate = double(tot - last_orders) * 1e9 / double(now - last_report);
            last_orders = tot; last_report = now;
        }
        if (!work) usleep(20);
    }
    for (auto& a : sim->agents) { a->soup.logout(); a->soup.close_now(); }
    std::fprintf(stderr, "agent_sim: exit. orders %" PRIu64 " cancels %" PRIu64 " replaces %" PRIu64 " fills %" PRIu64 " rejects %" PRIu64 "\n",
                 sim->orders_sent, sim->cancels_sent, sim->replaces_sent, sim->fills, sim->rejects);
    return 0;
}
