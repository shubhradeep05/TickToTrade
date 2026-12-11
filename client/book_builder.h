// Order-level (market-by-order) book builder (Step 5.4, DD-30).
//  * FlatHashMap<order_ref -> pool index>, Pool<BookOrder>.
//  * Per symbol and side: a sorted array of price levels with the BEST level at the back, so
//    the common operations (touching the top of book) are O(1)-ish. Capacity is reserved at
//    start-up; growth past it is counted (ladder_grow) rather than silently hidden.
//  * Own orders (DD-46) are tagged so the strategy can exclude its own size and estimate queue
//    position: shares ahead = shares at our price that arrived before us (lower ref).
#pragma once
#include <cstdint>
#include <cstring>
#include <vector>

#include "common/book_hash.h"
#include "common/flat_hash_map.h"
#include "common/pool.h"

namespace ttt::client {

enum class Apply : uint8_t { Ok, UnknownRef, DuplicateRef, Full, BadLocate };

struct BookOrder {
    uint64_t ref;
    uint32_t price;
    uint32_t shares;
    uint16_t locate;
    char side;
    uint8_t own;
};

struct PriceLevel { uint32_t price; uint32_t count; uint64_t shares; };

class SideLadder {
public:
    void init(bool is_bid, size_t reserve) { bid_ = is_bid; lv_.clear(); lv_.reserve(reserve); reserve_ = reserve; }
    bool better(uint32_t a, uint32_t b) const { return bid_ ? a > b : a < b; }
    // Index of the level with `price`, or the insertion position (as negative-1 encoded) if absent.
    long find(uint32_t price) const {
        long n = long(lv_.size());
        // Fast path: scan the top few levels from the back.
        for (long i = n - 1, k = 0; i >= 0 && k < 8; --i, ++k) {
            if (lv_[size_t(i)].price == price) return i;
            if (better(price, lv_[size_t(i)].price)) return -(i + 1) - 1;  // insert at i+1
        }
        // Binary search: array sorted worst..best.
        long lo = 0, hi = n;
        while (lo < hi) {
            long mid = (lo + hi) / 2;
            uint32_t p = lv_[size_t(mid)].price;
            if (p == price) return mid;
            if (better(price, p)) lo = mid + 1; else hi = mid;
        }
        return -lo - 1;
    }
    // Returns shares at the level BEFORE adding (useful for queue position).
    uint64_t add(uint32_t price, uint32_t shares, bool* grew) {
        long i = find(price);
        if (i >= 0) { auto& l = lv_[size_t(i)]; uint64_t before = l.shares; l.shares += shares; ++l.count; return before; }
        size_t pos = size_t(-i - 1);
        if (lv_.size() == lv_.capacity()) *grew = true;
        lv_.insert(lv_.begin() + long(pos), PriceLevel{price, 1, shares});
        return 0;
    }
    // Reduce shares; if remove_order, also decrement count. Erases empty levels.
    void reduce(uint32_t price, uint32_t shares, bool remove_order) {
        long i = find(price);
        if (i < 0) return;
        auto& l = lv_[size_t(i)];
        l.shares -= shares;
        if (remove_order) --l.count;
        if (l.count == 0) lv_.erase(lv_.begin() + i);
    }
    const PriceLevel* best() const { return lv_.empty() ? nullptr : &lv_.back(); }
    // k-th best (0 = best)
    const PriceLevel* level(size_t k) const { return k < lv_.size() ? &lv_[lv_.size() - 1 - k] : nullptr; }
    size_t depth() const { return lv_.size(); }
    uint64_t shares_at(uint32_t price) const { long i = find(price); return i >= 0 ? lv_[size_t(i)].shares : 0; }
    void clear() { lv_.clear(); }

private:
    bool bid_ = true;
    size_t reserve_ = 0;
    std::vector<PriceLevel> lv_;  // sorted worst .. best (best at back)
};

struct SymbolBook {
    SideLadder bids, asks;
    uint32_t orders = 0;
};

struct Top {
    uint32_t bid = 0, ask = 0;
    uint64_t bid_qty = 0, ask_qty = 0;
    uint32_t bid_n = 0, ask_n = 0;
};

struct OwnOrder {
    uint64_t ref = 0;
    uint64_t ahead = 0;     // shares ahead of us at our price
    uint16_t locate = 0;
    char side = 0;
    uint32_t price = 0;
    bool in_book = false;
};

struct BookStats {
    uint64_t applied = 0, unknown_ref = 0, duplicate_ref = 0, full = 0, crossed = 0, ladder_grow = 0, bad_locate = 0;
};

class BookBuilder {
public:
    static constexpr int kMaxOwn = 64;

    BookBuilder(uint32_t max_symbols = 64, uint32_t max_orders = 1u << 20, size_t level_reserve = 4096)
        : orders_(max_orders), refs_(uint64_t(max_orders) * 2), books_(max_symbols + 1), max_symbols_(max_symbols) {
        for (auto& b : books_) { b.bids.init(true, level_reserve); b.asks.init(false, level_reserve); }
    }
    void prefault() { orders_.prefault(); }

    void clear() {
        for (auto& b : books_) { b.bids.clear(); b.asks.clear(); b.orders = 0; }
        refs_.clear(); orders_.clear();
        for (int i = 0; i < own_n_; ++i) own_[i].in_book = false;
    }

    Apply add(uint16_t loc, uint64_t ref, char side, uint32_t price, uint32_t shares) {
        if (loc == 0 || loc > max_symbols_) { ++st_.bad_locate; return Apply::BadLocate; }
        if (refs_.find(ref) != FlatHashMap::kNotFound) { ++st_.duplicate_ref; return Apply::DuplicateRef; }
        uint32_t idx = orders_.alloc();
        if (idx == kNone) { ++st_.full; return Apply::Full; }
        if (!refs_.insert(ref, idx)) { orders_.free(idx); ++st_.full; return Apply::Full; }
        BookOrder& o = orders_[idx];
        o = BookOrder{ref, price, shares, loc, side, 0};
        SymbolBook& b = books_[loc];
        bool grew = false;
        uint64_t before = (side == 'B' ? b.bids : b.asks).add(price, shares, &grew);
        if (grew) ++st_.ladder_grow;
        ++b.orders; ++st_.applied;
        if (own_n_) {
            for (int i = 0; i < own_n_; ++i)
                if (own_[i].ref == ref) {
                    o.own = 1; own_[i].in_book = true; own_[i].ahead = before;
                    own_[i].locate = loc; own_[i].side = side; own_[i].price = price;
                }
        }
        return Apply::Ok;
    }
    // E / C / X: reduce; remove at zero (no D is sent when an order is fully executed).
    Apply reduce(uint64_t ref, uint32_t shares) {
        uint32_t idx = refs_.find(ref);
        if (idx == FlatHashMap::kNotFound) { ++st_.unknown_ref; return Apply::UnknownRef; }
        BookOrder& o = orders_[idx];
        if (shares > o.shares) shares = o.shares;  // defensive clamp
        on_reduced(o, shares);
        o.shares -= shares;
        SymbolBook& b = books_[o.locate];
        bool gone = o.shares == 0;
        (o.side == 'B' ? b.bids : b.asks).reduce(o.price, shares, gone);
        if (gone) erase(idx, o);
        ++st_.applied;
        return Apply::Ok;
    }
    Apply del(uint64_t ref) {
        uint32_t idx = refs_.find(ref);
        if (idx == FlatHashMap::kNotFound) { ++st_.unknown_ref; return Apply::UnknownRef; }
        BookOrder& o = orders_[idx];
        on_reduced(o, o.shares);
        SymbolBook& b = books_[o.locate];
        (o.side == 'B' ? b.bids : b.asks).reduce(o.price, o.shares, true);
        erase(idx, o);
        ++st_.applied;
        return Apply::Ok;
    }
    // U: delete old + add new at the back of the queue, same side and locate.
    Apply replace(uint64_t orig, uint64_t new_ref, uint32_t shares, uint32_t price) {
        uint32_t idx = refs_.find(orig);
        if (idx == FlatHashMap::kNotFound) { ++st_.unknown_ref; return Apply::UnknownRef; }
        BookOrder o = orders_[idx];
        del(orig);
        --st_.applied;
        return add(o.locate, new_ref, o.side, price, shares);
    }

    Top top(uint16_t loc) const {
        Top t;
        if (loc == 0 || loc > max_symbols_) return t;
        const SymbolBook& b = books_[loc];
        if (auto* l = b.bids.best()) { t.bid = l->price; t.bid_qty = l->shares; t.bid_n = l->count; }
        if (auto* l = b.asks.best()) { t.ask = l->price; t.ask_qty = l->shares; t.ask_n = l->count; }
        return t;
    }
    bool crossed(uint16_t loc) const { Top t = top(loc); return t.bid && t.ask && t.bid >= t.ask; }
    void note_crossed() { ++st_.crossed; }
    const SymbolBook& book(uint16_t loc) const { return books_[loc]; }
    uint64_t hash(uint16_t loc) const {
        BookHasher h;
        const SymbolBook& b = books_[loc];
        for (size_t k = 0; k < b.bids.depth(); ++k) { auto* l = b.bids.level(k); h.level('B', l->price, l->shares, l->count); }
        for (size_t k = 0; k < b.asks.depth(); ++k) { auto* l = b.asks.level(k); h.level('S', l->price, l->shares, l->count); }
        return h.h;
    }
    uint64_t resting_orders() const { return orders_.used(); }
    const BookStats& stats() const { return st_; }
    uint32_t max_symbols() const { return max_symbols_; }
    const BookOrder* find(uint64_t ref) const {
        uint32_t idx = refs_.find(ref);
        return idx == FlatHashMap::kNotFound ? nullptr : &orders_[idx];
    }

    // ---- own orders (DD-46) -----------------------------------------------------------
    // Called when OUCH Accepted gives us our ref. The ITCH A may already have arrived (then the
    // queue position is approximated as "everyone else at the level is ahead").
    void mark_own(uint64_t ref) {
        if (own_n_ == kMaxOwn) return;
        OwnOrder& w = own_[own_n_++];
        w = OwnOrder{}; w.ref = ref;
        uint32_t idx = refs_.find(ref);
        if (idx != FlatHashMap::kNotFound) {
            BookOrder& o = orders_[idx];
            o.own = 1; w.in_book = true; w.locate = o.locate; w.side = o.side; w.price = o.price;
            const SymbolBook& b = books_[o.locate];
            uint64_t lvl = (o.side == 'B' ? b.bids : b.asks).shares_at(o.price);
            w.ahead = lvl > o.shares ? lvl - o.shares : 0;
        }
    }
    void unmark_own(uint64_t ref) {
        for (int i = 0; i < own_n_; ++i)
            if (own_[i].ref == ref) { own_[i] = own_[--own_n_]; return; }
    }
    const OwnOrder* own(uint64_t ref) const {
        for (int i = 0; i < own_n_; ++i) if (own_[i].ref == ref) return &own_[i];
        return nullptr;
    }
    // Our own resting shares at (locate, side, price), as seen on the public feed.
    uint64_t own_shares_at(uint16_t loc, char side, uint32_t price) const {
        uint64_t s = 0;
        for (int i = 0; i < own_n_; ++i) {
            const OwnOrder& w = own_[i];
            if (w.in_book && w.locate == loc && w.side == side && w.price == price) {
                if (const BookOrder* o = find(w.ref)) s += o->shares;
            }
        }
        return s;
    }

private:
    void erase(uint32_t idx, BookOrder& o) {
        --books_[o.locate].orders;
        if (o.own) for (int i = 0; i < own_n_; ++i) if (own_[i].ref == o.ref) own_[i].in_book = false;
        refs_.erase(o.ref);
        orders_.free(idx);
    }
    // Shares leaving the queue ahead of one of our orders reduce our queue position.
    void on_reduced(const BookOrder& o, uint32_t shares) {
        if (!own_n_ || o.own) return;
        for (int i = 0; i < own_n_; ++i) {
            OwnOrder& w = own_[i];
            if (w.in_book && w.locate == o.locate && w.side == o.side && w.price == o.price && o.ref < w.ref)
                w.ahead = w.ahead > shares ? w.ahead - shares : 0;
        }
    }

    Pool<BookOrder> orders_;
    FlatHashMap refs_;
    std::vector<SymbolBook> books_;
    uint32_t max_symbols_;
    BookStats st_;
    OwnOrder own_[kMaxOwn];
    int own_n_ = 0;
};

}  // namespace ttt::client
