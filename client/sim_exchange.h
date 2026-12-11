// SimExchange: the backtester's in-process exchange (Step 9.2). Our orders reach it after a
// constant latency; fills come from a queue-position model driven by the recorded feed:
//   * when our order joins a level: queue_ahead = shares at that price at that moment;
//   * executions at our price shrink queue_ahead; once it goes below zero the rest of that
//     execution (and later ones) fill us, at our price, as maker ('A');
//   * cancels/deletes at our price shrink queue_ahead proportionally (assume cancels are spread
//     evenly through the queue);
//   * an execution at a WORSE price than ours on our side (a trade-through) fills us fully;
//   * a marketable order takes displayed liquidity level by level (taker, 'R').
// Known limits (DESIGN.md, DD-52): no market impact (our orders don't change the recorded flow
// or other agents' behaviour), simplified queue model, constant latency.
#pragma once
#include <cstdint>
#include <vector>

#include "client/book_builder.h"
#include "client/md_event.h"
#include "client/types.h"

namespace ttt::client {

template <class Core>
class SimExchange {
public:
    SimExchange(uint64_t latency_ns, uint16_t nsym) : latency_(latency_ns), book_(nsym, 1 << 20, 4096) {}
    void attach(Core* c) { core_ = c; }

    bool submit(const OrderRequest& r, uint64_t now) {
        if (pending_.size() >= 4096) return false;
        pending_.push_back({r, now + latency_});
        return true;
    }
    // Requests whose arrival time has come are processed against the current book.
    void advance(uint64_t now) {
        size_t k = 0;
        for (; k < pending_.size() && pending_[k].at <= now; ++k) process(pending_[k].r, pending_[k].at);
        if (k) pending_.erase(pending_.begin(), pending_.begin() + long(k));
    }
    // Every market-data event, BEFORE the strategy sees it (the exchange sees the market first).
    void on_md(const MdEvent& ev, uint64_t now) {
        switch (ev.kind) {
            case MdKind::Add: book_.add(ev.locate, ev.ref, ev.side, ev.price, ev.shares); break;
            case MdKind::Exec: {
                const BookOrder* o = book_.find(ev.ref);
                if (o) on_trade(o->locate, o->side, o->price, ev.shares, now);
                book_.reduce(ev.ref, ev.shares);
                break;
            }
            case MdKind::Cancel: case MdKind::Delete: {
                const BookOrder* o = book_.find(ev.ref);
                if (o) on_cancel(o->locate, o->side, o->price, ev.kind == MdKind::Delete ? o->shares : ev.shares);
                if (ev.kind == MdKind::Delete) book_.del(ev.ref); else book_.reduce(ev.ref, ev.shares);
                break;
            }
            case MdKind::Replace: {
                const BookOrder* o = book_.find(ev.ref);
                if (o) on_cancel(o->locate, o->side, o->price, o->shares);
                book_.replace(ev.ref, ev.new_ref, ev.shares, ev.price);
                break;
            }
            case MdKind::Reset: book_.clear(); break;
            default: break;
        }
    }
    uint64_t fills() const { return fills_; }
    uint64_t maker_fills() const { return maker_; }
    uint64_t taker_fills() const { return taker_; }

private:
    struct Pending { OrderRequest r; uint64_t at; };
    struct SimOrder { uint64_t token_id, ref; uint16_t loc; char side; uint32_t price, open; int64_t ahead; };

    void emit(ExecEvent e, uint64_t now) { e.ts = now; core_->on_exec(e, now); }

    void process(const OrderRequest& r, uint64_t now) {
        switch (r.type) {
            case ReqType::New: {
                ExecEvent a{}; a.kind = ExecKind::Accepted; a.token_id = r.token_id; a.locate = r.locate; a.side = r.side;
                a.price = r.price; a.shares = r.shares; a.ref = ++next_ref_;
                emit(a, now);
                SimOrder o{r.token_id, a.ref, r.locate, r.side, r.price, r.shares, 0};
                take_liquidity(o, now);
                if (o.open) { o.ahead = int64_t(level_shares(o)); live_.push_back(o); }
                break;
            }
            case ReqType::Cancel: {
                int i = find(r.token_id);
                if (i < 0) { ExecEvent j{}; j.kind = ExecKind::Rejected; j.token_id = r.token_id; j.reason = 'T'; emit(j, now); return; }
                ExecEvent c{}; c.kind = ExecKind::Canceled; c.token_id = r.token_id; c.shares = live_[size_t(i)].open; c.reason = 'U';
                live_.erase(live_.begin() + i);
                emit(c, now);
                break;
            }
            case ReqType::Replace: {
                int i = find(r.token_id);
                if (i < 0) { ExecEvent j{}; j.kind = ExecKind::Rejected; j.token_id = r.new_token_id; j.reason = 'T'; emit(j, now); return; }
                SimOrder o = live_[size_t(i)];
                live_.erase(live_.begin() + i);
                ExecEvent u{}; u.kind = ExecKind::Replaced; u.token_id = r.new_token_id; u.prev_token_id = r.token_id; u.locate = o.loc;
                u.side = o.side; u.price = r.price; u.shares = r.shares; u.ref = ++next_ref_;
                emit(u, now);
                SimOrder n{r.new_token_id, u.ref, o.loc, o.side, r.price, r.shares, 0};
                take_liquidity(n, now);
                if (n.open) { n.ahead = int64_t(level_shares(n)); live_.push_back(n); }
                break;
            }
        }
    }
    uint64_t level_shares(const SimOrder& o) const {
        const SymbolBook& b = book_.book(o.loc);
        return (o.side == 'B' ? b.bids : b.asks).shares_at(o.price);
    }
    // Marketable part trades against displayed liquidity (each level at most once; no impact).
    void take_liquidity(SimOrder& o, uint64_t now) {
        const SymbolBook& b = book_.book(o.loc);
        const SideLadder& opp = o.side == 'B' ? b.asks : b.bids;
        for (size_t k = 0; o.open && k < opp.depth(); ++k) {
            const PriceLevel* l = opp.level(k);
            if (o.side == 'B' ? l->price > o.price : l->price < o.price) break;
            uint32_t q = uint32_t(std::min<uint64_t>(o.open, l->shares));
            fill(o, q, l->price, 'R', now);
        }
    }
    void fill(SimOrder& o, uint32_t q, uint32_t px, char liq, uint64_t now) {
        if (!q) return;
        o.open -= q;
        ExecEvent e{}; e.kind = ExecKind::Executed; e.token_id = o.token_id; e.shares = q; e.price = px; e.liquidity = liq;
        e.match = ++next_match_;
        ++fills_; (liq == 'A' ? maker_ : taker_)++;
        emit(e, now);
    }
    void on_trade(uint16_t loc, char side, uint32_t px, uint32_t shares, uint64_t now) {
        for (size_t i = 0; i < live_.size();) {
            SimOrder& o = live_[i];
            if (o.loc != loc || o.side != side) { ++i; continue; }
            bool through = side == 'B' ? px < o.price : px > o.price;
            if (through) fill(o, o.open, o.price, 'A', now);
            else if (px == o.price) {
                o.ahead -= int64_t(shares);
                if (o.ahead < 0) { uint32_t q = uint32_t(std::min<int64_t>(o.open, -o.ahead)); o.ahead = 0; fill(o, q, o.price, 'A', now); }
            }
            if (o.open == 0) live_.erase(live_.begin() + long(i)); else ++i;
        }
    }
    void on_cancel(uint16_t loc, char side, uint32_t px, uint32_t cancelled) {
        for (auto& o : live_) {
            if (o.loc != loc || o.side != side || o.price != px || o.ahead <= 0) continue;
            uint64_t lvl = book_.book(loc).bids.shares_at(px);
            if (side == 'S') lvl = book_.book(loc).asks.shares_at(px);
            if (!lvl) { o.ahead = 0; continue; }
            o.ahead = int64_t(double(o.ahead) * double(lvl > cancelled ? lvl - cancelled : 0) / double(lvl));
        }
    }
    int find(uint64_t tok) const {
        for (size_t i = 0; i < live_.size(); ++i) if (live_[i].token_id == tok) return int(i);
        return -1;
    }

    uint64_t latency_;
    BookBuilder book_;
    Core* core_ = nullptr;
    std::vector<Pending> pending_;
    std::vector<SimOrder> live_;
    uint64_t next_ref_ = 1000000000000ULL, next_match_ = 0, fills_ = 0, maker_ = 0, taker_ = 0;
};

}  // namespace ttt::client
