// The strategy (Step 7.4): a market maker with an order-book imbalance signal and inventory
// skew. DD-43: it outputs a DESIRED STATE {bid px/qty, ask px/qty}; the order manager works out
// the actions. DD-45: deliberately simple - it exists to exercise the machinery, not to find alpha.
// DD-46: our own resting size is excluded from the imbalance.
#pragma once
#include <cmath>
#include <cstdint>

#include "client/book_builder.h"

namespace ttt::client {

struct StratParams {
    double alpha = 0.5;               // imbalance weight (in half-spreads)
    double kappa_ticks_per_share = 0.002;
    double half_width_ticks = 2;
    uint32_t base_size = 100;
    uint32_t max_spread_ticks = 12;
    int64_t max_position = 2000;
    uint32_t tick = 100;
};

struct Desired {
    uint32_t bid_px = 0, bid_qty = 0, ask_px = 0, ask_qty = 0;
    double imbalance = 0, fair = 0;
    bool any() const { return bid_qty || ask_qty; }
};

struct StratInput {
    Top top;
    uint64_t own_bid_qty = 0;  // our resting size at the best bid / ask (from the public feed)
    uint64_t own_ask_qty = 0;
    int64_t position = 0;
    bool tradable = false;     // feed LIVE and fresh, gateway up, not pulled/killed
};

inline Desired compute_quotes(const StratInput& in, const StratParams& p) {
    Desired d;
    const Top& t = in.top;
    if (!in.tradable || !t.bid || !t.ask || t.ask <= t.bid) return d;
    double tick = double(p.tick);
    double bid = double(t.bid) / tick, ask = double(t.ask) / tick;  // in ticks
    if (ask - bid > double(p.max_spread_ticks)) return d;                // spread too wide: pull
    double bq = double(t.bid_qty > in.own_bid_qty ? t.bid_qty - in.own_bid_qty : 0);
    double aq = double(t.ask_qty > in.own_ask_qty ? t.ask_qty - in.own_ask_qty : 0);
    double imb = (bq + aq) > 0 ? (bq - aq) / (bq + aq) : 0.0;
    double mid = (bid + ask) / 2.0, half_spread = (ask - bid) / 2.0;
    double fair = mid + p.alpha * imb * half_spread - p.kappa_ticks_per_share * double(in.position);
    int64_t qb = int64_t(std::floor(fair - p.half_width_ticks));
    int64_t qa = int64_t(std::ceil(fair + p.half_width_ticks));
    // Stay passive: never cross the opposite best.
    if (qb >= int64_t(ask)) qb = int64_t(ask) - 1;
    if (qa <= int64_t(bid)) qa = int64_t(bid) + 1;
    if (qa <= qb) qa = qb + 1;
    // Size shrinks as |position| approaches the limit.
    double frac = 1.0 - double(std::llabs(in.position)) / double(p.max_position);
    uint32_t size = frac <= 0 ? 0 : uint32_t(double(p.base_size) * frac) / 100 * 100;
    if (size == 0 && frac > 0) size = 100;
    d.imbalance = imb; d.fair = fair;
    if (size && qb > 0 && in.position + int64_t(size) <= p.max_position) { d.bid_px = uint32_t(qb) * p.tick; d.bid_qty = size; }
    if (size && qa > 0 && in.position - int64_t(size) >= -p.max_position) { d.ask_px = uint32_t(qa) * p.tick; d.ask_qty = size; }
    return d;
}

}  // namespace ttt::client
