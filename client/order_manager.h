// Order manager and the order state machine (Step 7.2). DD-42: exchange acknowledgements are
// the only truth - an order is live only after Accepted, cancelled only after Canceled.
//
//   PENDING_NEW --Accepted--> LIVE --Exec(partial)--> PARTIAL --Exec(rest)--> FILLED
//        |                     |  |                      |
//        |                     |  +--send cancel--> PENDING_CANCEL --Canceled--> CANCELED
//        |                     +--send replace--> PENDING_REPLACE --Replaced--> REPLACED (new token LIVE)
//        +--Rejected--> REJECTED          (fills may still arrive in PENDING_CANCEL/REPLACE!)
//        +--no ack in 500 ms--> UNKNOWN (alarm; still counted against limits)
// The legal transitions are a constexpr matrix; every illegal one is counted (and tested).
#pragma once
#include <cstdint>
#include <cstring>
#include <vector>

#include "common/flat_hash_map.h"
#include "common/pool.h"

namespace ttt::client {

enum class OrdState : uint8_t { PendingNew, Live, Partial, PendingCancel, PendingReplace, Filled, Canceled, Rejected, Replaced, Unknown, Count };
enum class OrdEvent : uint8_t { Accepted, ExecPartial, ExecFull, Canceled, Rejected, Replaced, ReplaceRejected, SendCancel, SendReplace, AckTimeout, Count };

inline const char* to_string(OrdState s) {
    static const char* n[] = {"PENDING_NEW", "LIVE", "PARTIAL", "PENDING_CANCEL", "PENDING_REPLACE", "FILLED", "CANCELED", "REJECTED", "REPLACED", "UNKNOWN"};
    return n[size_t(s)];
}

namespace detail {
constexpr OrdState I = OrdState::Count;  // illegal
using S = OrdState;
// rows: state; columns: Accepted, ExecPartial, ExecFull, Canceled, Rejected, Replaced, ReplaceRejected, SendCancel, SendReplace, AckTimeout
constexpr OrdState kNext[size_t(S::Count)][size_t(OrdEvent::Count)] = {
    /*PendingNew    */ {S::Live, I, I, S::Canceled, S::Rejected, I, I, I, I, S::Unknown},
    /*Live          */ {I, S::Partial, S::Filled, S::Canceled, I, I, I, S::PendingCancel, S::PendingReplace, I},
    /*Partial       */ {I, S::Partial, S::Filled, S::Canceled, I, I, I, S::PendingCancel, S::PendingReplace, I},
    /*PendingCancel */ {I, S::PendingCancel, S::Filled, S::Canceled, S::Unknown, I, I, I, I, I},
    /*PendingReplace*/ {I, S::PendingReplace, S::Filled, S::Canceled, I, S::Replaced, S::Live, I, I, I},
    /*Filled        */ {I, I, I, I, S::Filled, I, S::Filled, I, I, I},
    /*Canceled      */ {I, I, I, I, S::Canceled, I, S::Canceled, I, I, I},
    /*Rejected      */ {I, I, I, I, I, I, I, I, I, I},
    /*Replaced      */ {I, I, I, I, S::Replaced, I, I, I, I, I},
    /*Unknown       */ {S::Live, S::Partial, S::Filled, S::Canceled, S::Rejected, I, I, I, I, I},
};
}  // namespace detail

constexpr OrdState next_state(OrdState s, OrdEvent e) { return detail::kNext[size_t(s)][size_t(e)]; }
constexpr bool is_terminal(OrdState s) {
    return s == OrdState::Filled || s == OrdState::Canceled || s == OrdState::Rejected || s == OrdState::Replaced;
}

struct ClientOrder {
    uint64_t token_id = 0;
    uint64_t ref = 0;
    uint64_t sent_ns = 0, acked_ns = 0, state_ns = 0;
    uint64_t trigger_itch_ts = 0;
    uint64_t replaces = 0;      // token id of the order this one replaces (0 = none)
    uint64_t replaced_by = 0;   // token id of the pending replacement
    uint32_t price = 0, qty = 0, filled = 0;
    uint16_t locate = 0;
    char side = 'B';
    OrdState state = OrdState::PendingNew;
    bool adopted = false;
    uint32_t open_qty() const { return qty > filled ? qty - filled : 0; }
};

struct OmStats {
    uint64_t created = 0, illegal_transitions = 0, unknown_acks = 0, overfills = 0, adopted = 0, orphan_events = 0;
};

class OrderManager {
public:
    static constexpr int kMaxActive = 512;

    OrderManager(uint32_t capacity = 4096, uint16_t nsym = 64)
        : pool_(capacity), map_(uint64_t(capacity) * 4), nsym_(nsym), working_(size_t(nsym + 1) * 2, kNone) {
        retired_.reserve(capacity + 8192);  // never reallocates on the hot path
    }

    uint32_t create(uint64_t token_id, uint16_t loc, char side, uint32_t price, uint32_t qty, uint64_t now) {
        if (active_n_ >= kMaxActive) return kNone;
        uint32_t idx = pool_.alloc();
        if (idx == kNone) return kNone;
        if (!map_.insert(token_id, idx)) { pool_.free(idx); return kNone; }
        ClientOrder& o = pool_[idx];
        o = ClientOrder{};
        o.token_id = token_id; o.locate = loc; o.side = side; o.price = price; o.qty = qty;
        o.sent_ns = o.state_ns = now; o.state = OrdState::PendingNew;
        active_[active_n_++] = idx;
        ++st_.created;
        return idx;
    }
    // Apply an event; returns false (and counts) if the transition is illegal.
    bool apply(uint32_t idx, OrdEvent ev, uint64_t now) {
        ClientOrder& o = pool_[idx];
        OrdState n = next_state(o.state, ev);
        if (n == OrdState::Count) { ++st_.illegal_transitions; return false; }
        if (ev == OrdEvent::ReplaceRejected && n == OrdState::Live && o.filled) n = OrdState::Partial;
        if (o.state == OrdState::Unknown && ev == OrdEvent::Accepted) ++st_.unknown_acks;
        bool was_terminal = is_terminal(o.state);
        o.state = n; o.state_ns = now;
        if (is_terminal(n) && !was_terminal) retire(idx);  // retire once (Filled+Rejected self-loop must not double-free)
        return true;
    }
    // The exchange restarted (new session): the order no longer exists anywhere. Retire it.
    void force_cancel(uint32_t idx, uint64_t now) {
        ClientOrder& o = pool_[idx];
        if (is_terminal(o.state)) return;
        o.state = OrdState::Canceled; o.state_ns = now;
        retire(idx);
    }
    // Fill bookkeeping; returns false on an overfill (should-never-happen -> kill switch).
    bool add_fill(uint32_t idx, uint32_t qty) {
        ClientOrder& o = pool_[idx];
        o.filled += qty;
        if (o.filled > o.qty) { ++st_.overfills; return false; }
        return true;
    }
    // Recovered from a replay after a restart: an order we don't know about yet.
    uint32_t adopt(uint64_t token_id, uint16_t loc, char side, uint32_t price, uint32_t qty, uint64_t ref, uint64_t now) {
        uint32_t idx = create(token_id, loc, side, price, qty, now);
        if (idx == kNone) return kNone;
        pool_[idx].ref = ref; pool_[idx].adopted = true; pool_[idx].state = OrdState::Live;
        ++st_.adopted;
        return idx;
    }

    uint32_t find(uint64_t token_id) const { return map_.find(token_id); }
    ClientOrder& operator[](uint32_t idx) { return pool_[idx]; }
    const ClientOrder& operator[](uint32_t idx) const { return pool_[idx]; }

    // The working quote per (symbol, side): at most one order is "the" quote.
    uint32_t& working(uint16_t loc, char side) { return working_[size_t(loc) * 2 + (side == 'B' ? 0 : 1)]; }

    // Active (non-terminal) orders, for exposure and kill/cancel-all.
    int active_count() const { return active_n_; }
    uint32_t active(int i) const { return active_[i]; }

    // Worst-case open quantity per side for a symbol (DD-48): every open order may fill.
    void open_qty(uint16_t loc, uint64_t& buy, uint64_t& sell) const {
        buy = sell = 0;
        for (int i = 0; i < active_n_; ++i) {
            const ClientOrder& o = pool_[active_[i]];
            if (o.locate != loc) continue;
            (o.side == 'B' ? buy : sell) += o.open_qty();
        }
    }
    uint64_t open_notional() const {
        uint64_t n = 0;
        for (int i = 0; i < active_n_; ++i) { const ClientOrder& o = pool_[active_[i]]; n += uint64_t(o.open_qty()) * o.price; }
        return n;
    }
    // Best (most aggressive) resting own price on a side, for client-side self-trade prevention.
    uint32_t own_best(uint16_t loc, char side) const {
        uint32_t best = 0;
        for (int i = 0; i < active_n_; ++i) {
            const ClientOrder& o = pool_[active_[i]];
            if (o.locate != loc || o.side != side) continue;
            if (!best || (side == 'B' ? o.price > best : o.price < best)) best = o.price;
        }
        return best;
    }
    const OmStats& stats() const { return st_; }
    OmStats& stats_mut() { return st_; }
    uint32_t pool_used() const { return pool_.used(); }

private:
    void retire(uint32_t idx) {
        for (int i = 0; i < active_n_; ++i)
            if (active_[i] == idx) { active_[i] = active_[--active_n_]; break; }
        ClientOrder& o = pool_[idx];
        for (auto& w : working_) if (w == idx) w = kNone;
        // Keep terminal records findable for late messages until the pool needs space: we free
        // the oldest terminal record lazily by recycling (map entry removed with it).
        retired_.push_back(idx);
        if (retired_.size() > pool_.capacity() / 2) {
            uint32_t old = retired_[retired_head_++];
            map_.erase(pool_[old].token_id);
            pool_.free(old);
            if (retired_head_ > 4096) { retired_.erase(retired_.begin(), retired_.begin() + long(retired_head_)); retired_head_ = 0; }
        }
        (void)o;
    }

    Pool<ClientOrder> pool_;
    FlatHashMap map_;
    uint16_t nsym_;
    std::vector<uint32_t> working_;
    uint32_t active_[kMaxActive];
    int active_n_ = 0;
    std::vector<uint32_t> retired_;
    size_t retired_head_ = 0;
    OmStats st_;
};

}  // namespace ttt::client
