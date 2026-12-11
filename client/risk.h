// Pre-trade risk (Step 7.5) and the two-level stop (Step 7.6).
// DD-47: runs synchronously on T2 right before the order is enqueued, cheapest check first,
//        stopping at the first failure; returns an enum (no exceptions).
// DD-48: position limits use WORST-CASE exposure (every open order fills).
// DD-49: soft "pull quotes" (automatic) vs hard kill (manual reset only).
#pragma once
#include <cstdint>
#include <cstdlib>
#include <vector>

#include "client/types.h"
#include "common/token_bucket.h"

namespace ttt::client {

enum class RiskResult : uint8_t {
    Ok = 0, Killed, FeedNotLive, SymbolDisabled, BadQty, BadTick, Collar, NoRefPrice, SelfCross, Position, Notional,
    OpenOrders, RateSymbol, RateGlobal, Duplicate, QueueFull, Count
};
inline const char* to_string(RiskResult r) {
    static const char* n[] = {"ok", "killed", "feed_not_live", "symbol_disabled", "bad_qty", "bad_tick", "collar", "no_ref_price",
                              "self_cross", "position", "notional", "open_orders", "rate_symbol", "rate_global", "duplicate", "queue_full"};
    return n[size_t(r)];
}

struct RiskLimits {
    uint32_t max_order_qty = 1000;
    uint32_t collar_ticks = 20;
    int64_t max_position = 2000;
    uint64_t max_notional = 1000000ULL * 10000ULL;  // $1M in price units
    int max_open_orders = 50;
    uint64_t rate_per_symbol = 100, rate_burst = 20, global_rate = 400;
    uint64_t dup_window_ns = 1000000;  // 1 ms
    uint32_t tick = 100;
};

// What T2 knows at check time (computed from state it owns).
struct RiskContext {
    bool kill = false;
    bool feed_tradable = false;
    bool symbol_enabled = false;
    uint32_t mid = 0;              // reference price (price units); 0 = none
    uint32_t own_best_opposite = 0;
    int64_t position = 0;
    uint64_t open_buy = 0, open_sell = 0;
    uint64_t gross_notional = 0;   // sum|pos*px| + open order notional (price units * shares)
    int open_orders = 0;
};

class PreTradeRisk {
public:
    void init(const RiskLimits& l, uint16_t nsym, uint64_t now) {
        lim_ = l;
        sym_rate_.assign(nsym + 1, TokenBucket{});
        for (auto& b : sym_rate_) b.init(l.rate_per_symbol, l.rate_burst, now);
        global_.init(l.global_rate, l.rate_burst * 2, now);
        last_.assign(nsym + 1, Last{});
    }
    const RiskLimits& limits() const { return lim_; }

    // r.type must be New or Replace (cancels are always allowed: they only reduce risk).
    RiskResult check(const OrderRequest& r, const RiskContext& c, uint64_t now) {
        RiskResult res = check_impl(r, c, now);
        ++counts_[size_t(res)];
        return res;
    }
    uint64_t count(RiskResult r) const { return counts_[size_t(r)]; }
    uint64_t total_rejects() const { uint64_t t = 0; for (size_t i = 1; i < size_t(RiskResult::Count); ++i) t += counts_[i]; return t; }
    void count_external(RiskResult r) { ++counts_[size_t(r)]; }

private:
    struct Last { char side = 0; uint32_t price = 0, qty = 0; uint64_t ns = 0; };

    RiskResult check_impl(const OrderRequest& r, const RiskContext& c, uint64_t now) {
        if (c.kill) return RiskResult::Killed;                                       // 1
        if (!c.feed_tradable) return RiskResult::FeedNotLive;                        // 2
        if (!c.symbol_enabled) return RiskResult::SymbolDisabled;                    // 3
        if (r.shares == 0 || r.shares > lim_.max_order_qty) return RiskResult::BadQty;  // 4
        if (r.price == 0 || r.price % lim_.tick) return RiskResult::BadTick;         // 5
        if (!c.mid) return RiskResult::NoRefPrice;
        uint64_t diff = r.price > c.mid ? r.price - c.mid : c.mid - r.price;
        if (diff > uint64_t(lim_.collar_ticks) * lim_.tick) return RiskResult::Collar;
        if (c.own_best_opposite) {                                                    // 6
            if (r.side == 'B' ? r.price >= c.own_best_opposite : r.price <= c.own_best_opposite) return RiskResult::SelfCross;
        }
        if (r.side == 'B') {                                                          // 7
            if (c.position + int64_t(c.open_buy) + int64_t(r.shares) > lim_.max_position) return RiskResult::Position;
        } else {
            if (c.position - int64_t(c.open_sell) - int64_t(r.shares) < -lim_.max_position) return RiskResult::Position;
        }
        if (c.gross_notional + uint64_t(r.shares) * r.price > lim_.max_notional) return RiskResult::Notional;  // 8
        if (c.open_orders >= lim_.max_open_orders) return RiskResult::OpenOrders;     // 9
        if (!sym_rate_[r.locate].try_take(now)) return RiskResult::RateSymbol;        // 10
        if (!global_.try_take(now)) return RiskResult::RateGlobal;
        Last& l = last_[r.locate];                                                    // 11
        if (l.side == r.side && l.price == r.price && l.qty == r.shares && now - l.ns < lim_.dup_window_ns) return RiskResult::Duplicate;
        l = Last{r.side, r.price, r.shares, now};
        return RiskResult::Ok;
    }

    RiskLimits lim_;
    std::vector<TokenBucket> sym_rate_;
    TokenBucket global_;
    std::vector<Last> last_;
    uint64_t counts_[size_t(RiskResult::Count)] = {};
};

enum class KillReason : uint8_t { None = 0, Manual, DailyLoss, RejectRate, Overfill, ExecQueueFull, PositionBreach, GatewayDown, Shutdown };
inline const char* to_string(KillReason k) {
    static const char* n[] = {"none", "manual", "daily_loss", "reject_rate", "overfill", "exec_queue_full", "position_breach", "gateway_down", "shutdown"};
    return n[size_t(k)];
}

// Hard kill: blocks all new orders, cancel-all, alarm. Reset is manual only.
class KillSwitch {
public:
    bool trip(KillReason r, uint64_t now) {
        if (tripped_) return false;
        tripped_ = true; reason_ = r; at_ = now; ++trips_;
        return true;
    }
    void reset() { tripped_ = false; reason_ = KillReason::None; }
    bool tripped() const { return tripped_; }
    KillReason reason() const { return reason_; }
    uint64_t at() const { return at_; }
    uint64_t trips() const { return trips_; }
private:
    bool tripped_ = false;
    KillReason reason_ = KillReason::None;
    uint64_t at_ = 0, trips_ = 0;
};

}  // namespace ttt::client
