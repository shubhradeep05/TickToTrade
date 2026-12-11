// Positions and PnL (Step 7.3), owned by T2 and updated ONLY from private OUCH executions
// (DD-37). All money in integer price units (1/10000 dollar).
#pragma once
#include <cstdint>
#include <cstdlib>
#include <vector>

namespace ttt::client {

struct SymPos {
    int64_t position = 0;
    int64_t open_cost = 0;      // sum(price*qty) of the open position (sign follows the position)
    int64_t realized = 0;       // units
    int64_t fees = 0;           // units (rebates negative)
    uint64_t bought = 0, sold = 0, fills = 0;
    int64_t avg_cost() const { return position ? open_cost / position : 0; }
    // mid in price units
    int64_t unrealized(int64_t mid) const { return position ? position * mid - open_cost : 0; }
};

struct FeeModel {
    int64_t maker_per_share = -20;  // -$0.0020 (rebate)
    int64_t taker_per_share = 30;   // +$0.0030
};

class Positions {
public:
    explicit Positions(size_t nsym = 64) : p_(nsym + 1) {}
    void set_fees(FeeModel f) { fees_ = f; }

    void on_fill(uint16_t loc, char side, uint32_t qty, uint32_t price, char liquidity) {
        SymPos& s = p_[loc];
        int64_t q = int64_t(qty), px = int64_t(price);
        ++s.fills;
        if (side == 'B') s.bought += qty; else s.sold += qty;
        s.fees += q * (liquidity == 'R' ? fees_.taker_per_share : fees_.maker_per_share);
        int64_t dir = side == 'B' ? 1 : -1;
        int64_t pos = s.position;
        if (pos == 0 || (pos > 0) == (dir > 0)) {          // opening / increasing
            s.position += dir * q;
            s.open_cost += dir * q * px;
            return;
        }
        int64_t close_q = std::llabs(pos) < q ? std::llabs(pos) : q;  // reducing (maybe flipping)
        int64_t avg = s.open_cost / pos;                                 // per-share cost (positive)
        s.realized += (pos > 0 ? (px - avg) : (avg - px)) * close_q;
        s.open_cost -= (pos > 0 ? 1 : -1) * avg * close_q;
        s.position += dir * close_q;
        if (s.position == 0) s.open_cost = 0;
        int64_t rest = q - close_q;
        if (rest > 0) { s.position += dir * rest; s.open_cost += dir * rest * px; }
    }
    const SymPos& operator[](uint16_t loc) const { return p_[loc]; }
    int64_t position(uint16_t loc) const { return p_[loc].position; }
    size_t size() const { return p_.size(); }
    // Total PnL (realized - fees + unrealized at the given mids).
    template <class MidFn>
    int64_t total_pnl(MidFn&& mid) const {
        int64_t t = 0;
        for (uint16_t l = 1; l < p_.size(); ++l) {
            const SymPos& s = p_[l];
            t += s.realized - s.fees;
            if (s.position) { int64_t m = mid(l); if (m) t += s.unrealized(m); }
        }
        return t;
    }

private:
    std::vector<SymPos> p_;
    FeeModel fees_;
};

}  // namespace ttt::client
