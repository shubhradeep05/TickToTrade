// Multi-symbol price-time matching engine (Stage 2).
// DD-16: a pure function of (session, OUCH message, now_ns). It never touches sockets; it emits
// public ITCH messages via sink.pub(...) and private OUCH replies via sink.priv(session, ...).
// DD-17: everything is emitted in the order it happened, from one thread.
//
// Event -> ITCH mapping (Step 2.3):
//   order rests (fully or remainder) -> A      resting order trades -> E (resting ref)
//   partial cancel -> X                        full cancel -> D
//   replace of resting order -> U (or D + A if the new price is marketable, so the book never crosses)
//   aggressor's executed part -> nothing       IOC remainder -> OUCH C 'I' only
// Self-trade policy: cancel newest (incoming remainder cancelled with reason 'S').
#pragma once
#include <algorithm>
#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/book_hash.h"
#include "common/flat_hash_map.h"
#include "common/pool.h"
#include "protocol/itch.h"
#include "protocol/ouch_lite.h"

namespace ttt::exch {

struct SymbolInfo {
    itch::Stock stock{};
    uint32_t ref_price = 0;  // reference for the collar until the first trade
    uint32_t round_lot = 100;
};

struct EngineConfig {
    uint32_t max_orders = 1u << 20;
    uint32_t max_shares = 1000000;
    uint32_t collar_pct = 10;
    uint32_t tick = 100;
};

enum class Phase : uint8_t { PreOpen, Open, Closed };

struct Order {
    uint64_t ref = 0;
    uint64_t ts = 0;
    ouch::Token token{};
    uint32_t session = 0;
    uint32_t price = 0;
    uint32_t remaining = 0;
    uint32_t tif = ouch::kTifDay;
    uint32_t prev = kNone, next = kNone;
    uint16_t locate = 0;
    char side = 'B';
};

struct Level { uint32_t head = kNone, tail = kNone; uint64_t total = 0; uint32_t count = 0; };

struct Book {
    std::map<uint32_t, Level, std::greater<uint32_t>> bids;  // best (highest) first
    std::map<uint32_t, Level> asks;                           // best (lowest) first
    uint32_t last_trade = 0;
};

struct SessionState {
    std::string user;
    std::unordered_map<ouch::Token, uint32_t, ouch::TokenHash> live;  // token -> order index
    std::unordered_set<ouch::Token, ouch::TokenHash> used;
    std::vector<int64_t> position;  // per locate
    std::vector<int64_t> bought, sold;
};

struct EngineStats {
    uint64_t orders_in = 0, cancels_in = 0, replaces_in = 0, rejects = 0, fills = 0;
    uint64_t entered_shares = 0, executed_shares = 0, cancelled_shares = 0;
};

template <class Sink>
class MatchingEngine {
public:
    MatchingEngine(std::vector<SymbolInfo> syms, EngineConfig cfg, Sink& sink)
        : syms_(std::move(syms)), cfg_(cfg), sink_(sink), pool_(cfg.max_orders), refs_(uint64_t(cfg.max_orders) * 2) {
        books_.resize(syms_.size() + 1);  // locate 1..N
    }

    uint32_t add_session(const std::string& user) {
        sessions_.push_back({});
        auto& s = sessions_.back();
        s.user = user;
        s.position.assign(syms_.size() + 1, 0); s.bought.assign(syms_.size() + 1, 0); s.sold.assign(syms_.size() + 1, 0);
        return uint32_t(sessions_.size() - 1);
    }
    size_t num_sessions() const { return sessions_.size(); }
    const SessionState& session(uint32_t s) const { return sessions_[s]; }

    // Session start: S/O, R x N, S/S, S/Q (market open).
    void start_of_day(uint64_t now) {
        sys_event('O', now);
        for (size_t i = 0; i < syms_.size(); ++i) {
            itch::StockDirectory r; r.locate = uint16_t(i + 1); r.ts = now; r.stock = syms_[i].stock; r.round_lot = syms_[i].round_lot;
            sink_.pub(r);
        }
        sys_event('S', now);
        sys_event('Q', now);
        phase_ = Phase::Open;
    }
    // Session end: S/M, S/E, S/C. Resting orders stay on the books (for end-of-day hashes).
    void end_of_day(uint64_t now) {
        sys_event('M', now);
        phase_ = Phase::Closed;
        sys_event('E', now);
        sys_event('C', now);
    }
    Phase phase() const { return phase_; }

    // ---- order entry ------------------------------------------------------------------
    void on_enter(uint32_t sid, const ouch::EnterOrder& m, uint64_t now) {
        ++st_.orders_in;
        SessionState& s = sessions_[sid];
        if (!s.used.insert(m.token).second) return reject(sid, m.token, 'D', now);
        uint16_t loc = locate_of(m.stock);
        if (!loc) return reject(sid, m.token, 'S', now);
        char why = validate(loc, m.side, m.shares, m.price);
        if (why) return reject(sid, m.token, why, now);

        Order o;
        o.ref = next_ref_++; o.ts = now; o.token = m.token; o.session = sid; o.price = m.price;
        o.remaining = m.shares; o.tif = (m.tif == ouch::kTifIoc) ? ouch::kTifIoc : ouch::kTifDay; o.locate = loc; o.side = m.side;
        st_.entered_shares += m.shares;

        ouch::Accepted a; a.ts = now; a.token = m.token; a.side = m.side; a.shares = m.shares; a.stock = syms_[loc - 1].stock;
        a.price = m.price; a.tif = o.tif; a.ref = o.ref; a.state = 'L';
        sink_.priv(sid, a);
        execute_and_rest(o, now);
    }

    void on_cancel(uint32_t sid, const ouch::CancelOrder& m, uint64_t now) {
        ++st_.cancels_in;
        if (phase_ != Phase::Open) return reject(sid, m.token, 'H', now);  // books are frozen after the close
        SessionState& s = sessions_[sid];
        auto it = s.live.find(m.token);
        if (it == s.live.end()) return reject(sid, m.token, 'T', now);
        uint32_t idx = it->second;
        Order& o = pool_[idx];
        if (m.shares >= o.remaining) return;  // nothing to cancel
        uint32_t dec = o.remaining - m.shares;
        ouch::Canceled c; c.ts = now; c.token = o.token; c.decrement = dec; c.reason = 'U';
        st_.cancelled_shares += dec;
        if (m.shares == 0) {
            itch::OrderDelete d; d.locate = o.locate; d.ts = now; d.ref = o.ref;
            sink_.pub(d);
            remove_order(idx);
        } else {
            itch::OrderCancel x; x.locate = o.locate; x.ts = now; x.ref = o.ref; x.shares = dec;
            sink_.pub(x);
            o.remaining -= dec;
            level_of(o).total -= dec;
        }
        sink_.priv(sid, c);
    }

    void on_replace(uint32_t sid, const ouch::ReplaceOrder& m, uint64_t now) {
        ++st_.replaces_in;
        SessionState& s = sessions_[sid];
        if (!s.used.insert(m.replacement).second) return reject(sid, m.replacement, 'D', now);
        auto it = s.live.find(m.existing);
        if (it == s.live.end()) return reject(sid, m.replacement, 'T', now);
        uint32_t idx = it->second;
        Order old = pool_[idx];
        char why = validate(old.locate, old.side, m.shares, m.price);
        if (why) return reject(sid, m.replacement, why, now);

        Order n = old;
        n.ref = next_ref_++; n.ts = now; n.token = m.replacement; n.price = m.price; n.remaining = m.shares;
        n.prev = n.next = kNone;
        st_.cancelled_shares += old.remaining;
        st_.entered_shares += m.shares;

        ouch::Replaced r; r.ts = now; r.token = n.token; r.side = n.side; r.shares = n.remaining;
        r.stock = syms_[n.locate - 1].stock; r.price = n.price; r.tif = n.tif; r.ref = n.ref; r.state = 'L';
        r.previous = old.token;

        if (marketable(n)) {
            // D old, then the new order trades as an aggressor; any remainder rests with an A.
            itch::OrderDelete d; d.locate = old.locate; d.ts = now; d.ref = old.ref;
            sink_.pub(d);
            remove_order(idx);
            sink_.priv(sid, r);
            execute_and_rest(n, now);
        } else {
            itch::OrderReplace u; u.locate = n.locate; u.ts = now; u.orig_ref = old.ref; u.new_ref = n.ref;
            u.shares = n.remaining; u.price = n.price;
            sink_.pub(u);
            remove_order(idx);
            rest(n);
            sink_.priv(sid, r);
        }
    }

    // Cancel every live order of a session (cancel-on-disconnect 'D', supervisory/kill 'S').
    void cancel_all(uint32_t sid, char reason, uint64_t now) {
        if (phase_ == Phase::Closed) return;  // books are frozen after the close (end-of-day hashes)
        SessionState& s = sessions_[sid];
        std::vector<uint32_t> idxs;
        for (auto& [tok, idx] : s.live) idxs.push_back(idx);
        // Deterministic order (by ref) so replay is byte-identical.
        std::sort(idxs.begin(), idxs.end(), [&](uint32_t a, uint32_t b) { return pool_[a].ref < pool_[b].ref; });
        for (uint32_t idx : idxs) {
            Order& o = pool_[idx];
            itch::OrderDelete d; d.locate = o.locate; d.ts = now; d.ref = o.ref;
            sink_.pub(d);
            ouch::Canceled c; c.ts = now; c.token = o.token; c.decrement = o.remaining; c.reason = reason;
            st_.cancelled_shares += o.remaining;
            remove_order(idx);
            sink_.priv(sid, c);
        }
    }

    // ---- queries ----------------------------------------------------------------------
    const std::vector<SymbolInfo>& symbols() const { return syms_; }
    uint16_t locate_of(const itch::Stock& st) const {
        for (size_t i = 0; i < syms_.size(); ++i) if (syms_[i].stock == st) return uint16_t(i + 1);
        return 0;
    }
    const EngineStats& stats() const { return st_; }
    uint64_t resting_orders() const { return pool_.used(); }
    uint64_t resting_shares() const {
        uint64_t t = 0;
        for (size_t l = 1; l < books_.size(); ++l) {
            for (auto& [p, lv] : books_[l].bids) t += lv.total;
            for (auto& [p, lv] : books_[l].asks) t += lv.total;
        }
        return t;
    }
    uint32_t best_bid(uint16_t loc) const { auto& b = books_[loc].bids; return b.empty() ? 0 : b.begin()->first; }
    uint32_t best_ask(uint16_t loc) const { auto& a = books_[loc].asks; return a.empty() ? 0 : a.begin()->first; }
    uint32_t last_trade(uint16_t loc) const { return books_[loc].last_trade; }

    // f(side, price, total_shares, count), best first, bids then asks.
    template <class F> void for_each_level(uint16_t loc, F&& f) const {
        for (auto& [p, lv] : books_[loc].bids) f('B', p, lv.total, lv.count);
        for (auto& [p, lv] : books_[loc].asks) f('S', p, lv.total, lv.count);
    }
    // f(const Order&) for every resting order: bids best first then asks, time priority within a level.
    template <class F> void for_each_order(uint16_t loc, F&& f) const {
        auto walk = [&](const Level& lv) { for (uint32_t i = lv.head; i != kNone; i = pool_[i].next) f(pool_[i]); };
        for (auto& [p, lv] : books_[loc].bids) walk(lv);
        for (auto& [p, lv] : books_[loc].asks) walk(lv);
    }
    uint64_t book_hash(uint16_t loc) const {
        BookHasher h;
        for_each_level(loc, [&](char side, uint32_t px, uint64_t sh, uint32_t n) { h.level(side, px, sh, n); });
        return h.h;
    }
    bool crossed(uint16_t loc) const {
        uint32_t b = best_bid(loc), a = best_ask(loc);
        return b && a && b >= a;
    }

private:
    void sys_event(char code, uint64_t now) {
        itch::SystemEvent e; e.ts = now; e.event_code = code; sink_.pub(e);
    }
    void reject(uint32_t sid, const ouch::Token& t, char reason, uint64_t now) {
        ++st_.rejects;
        ouch::Rejected j; j.ts = now; j.token = t; j.reason = reason; sink_.priv(sid, j);
    }
    // Returns a reject reason or 0.
    char validate(uint16_t loc, char side, uint32_t shares, uint32_t price) const {
        if (phase_ != Phase::Open) return 'H';
        if (side != 'B' && side != 'S') return 'Z';
        if (shares == 0 || shares > cfg_.max_shares) return 'Z';
        if (price == 0 || price % cfg_.tick != 0) return 'X';
        uint64_t ref = books_[loc].last_trade ? books_[loc].last_trade : syms_[loc - 1].ref_price;
        uint64_t diff = price > ref ? price - ref : ref - price;
        if (ref && diff * 100 > ref * cfg_.collar_pct) return 'R';
        if (pool_.full()) return 'R';
        return 0;
    }
    bool marketable(const Order& o) const {
        if (o.side == 'B') { uint32_t a = best_ask(o.locate); return a && a <= o.price; }
        uint32_t b = best_bid(o.locate); return b && b >= o.price;
    }
    Level& level_of(const Order& o) {
        return o.side == 'B' ? books_[o.locate].bids[o.price] : books_[o.locate].asks[o.price];
    }

    template <class Side>
    void match_side(Order& o, Side& opp, uint64_t now, bool& stp) {
        Book& bk = books_[o.locate];
        while (o.remaining > 0 && !opp.empty()) {
            auto lit = opp.begin();
            uint32_t px = lit->first;
            if (o.side == 'B' ? px > o.price : px < o.price) break;
            Level& lv = lit->second;
            uint32_t ridx = lv.head;
            Order& r = pool_[ridx];
            if (r.session == o.session) { stp = true; return; }
            uint32_t q = o.remaining < r.remaining ? o.remaining : r.remaining;
            uint64_t match = next_match_++;
            ++st_.fills; st_.executed_shares += q;
            itch::OrderExecuted e; e.locate = r.locate; e.ts = now; e.ref = r.ref; e.shares = q; e.match = match;
            sink_.pub(e);
            ouch::Executed me; me.ts = now; me.token = r.token; me.shares = q; me.price = px; me.liquidity = 'A'; me.match = match;
            ouch::Executed te = me; te.token = o.token; te.liquidity = 'R';
            apply_position(r.session, r.locate, r.side, q);
            apply_position(o.session, o.locate, o.side, q);
            bk.last_trade = px;
            r.remaining -= q; lv.total -= q; o.remaining -= q;
            uint32_t maker_session = r.session;
            if (r.remaining == 0) remove_order(ridx);  // fully executed: no D on the feed
            sink_.priv(maker_session, me);
            sink_.priv(o.session, te);
        }
    }

    void execute_and_rest(Order& o, uint64_t now) {
        bool stp = false;
        if (o.side == 'B') match_side(o, books_[o.locate].asks, now, stp);
        else match_side(o, books_[o.locate].bids, now, stp);
        if (o.remaining == 0) return;
        if (stp || o.tif == ouch::kTifIoc) {
            ouch::Canceled c; c.ts = now; c.token = o.token; c.decrement = o.remaining; c.reason = stp ? 'S' : 'I';
            st_.cancelled_shares += o.remaining;
            sink_.priv(o.session, c);
            return;
        }
        itch::AddOrder a; a.locate = o.locate; a.ts = now; a.ref = o.ref; a.side = o.side; a.shares = o.remaining;
        a.stock = syms_[o.locate - 1].stock; a.price = o.price;
        sink_.pub(a);
        rest(o);
    }

    void rest(const Order& o) {
        uint32_t idx = pool_.alloc();  // validate() guaranteed space
        Order& n = pool_[idx];
        n = o; n.prev = n.next = kNone;
        Level& lv = level_of(n);
        n.prev = lv.tail;
        if (lv.tail != kNone) pool_[lv.tail].next = idx; else lv.head = idx;
        lv.tail = idx; lv.total += n.remaining; ++lv.count;
        refs_.insert(n.ref, idx);
        sessions_[n.session].live[n.token] = idx;
    }

    void remove_order(uint32_t idx) {
        Order& o = pool_[idx];
        Book& bk = books_[o.locate];
        auto unlink = [&](auto& side) {
            auto it = side.find(o.price);
            Level& lv = it->second;
            if (o.prev != kNone) pool_[o.prev].next = o.next; else lv.head = o.next;
            if (o.next != kNone) pool_[o.next].prev = o.prev; else lv.tail = o.prev;
            lv.total -= o.remaining; --lv.count;
            if (lv.count == 0) side.erase(it);
        };
        if (o.side == 'B') unlink(bk.bids); else unlink(bk.asks);
        refs_.erase(o.ref);
        sessions_[o.session].live.erase(o.token);
        pool_.free(idx);
    }

    void apply_position(uint32_t sid, uint16_t loc, char side, uint32_t q) {
        auto& s = sessions_[sid];
        if (side == 'B') { s.position[loc] += q; s.bought[loc] += q; }
        else { s.position[loc] -= q; s.sold[loc] += q; }
    }

    std::vector<SymbolInfo> syms_;
    EngineConfig cfg_;
    Sink& sink_;
    Pool<Order> pool_;
    FlatHashMap refs_;
    std::vector<Book> books_;
    std::vector<SessionState> sessions_;
    EngineStats st_;
    Phase phase_ = Phase::PreOpen;
    uint64_t next_ref_ = 1, next_match_ = 1;
};

}  // namespace ttt::exch
