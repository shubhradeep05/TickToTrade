// End-of-session book hash (Step 5.5): FNV-1a over (side, price, shares, order_count) of every
// level, bids best->worst then asks best->worst. Exchange and client compute the same thing.
#pragma once
#include <cstdint>

namespace ttt {

struct BookHasher {
    uint64_t h = 1469598103934665603ULL;
    void byte(uint8_t b) { h ^= b; h *= 1099511628211ULL; }
    void u64(uint64_t v) { for (int i = 0; i < 8; ++i) byte(uint8_t(v >> (8 * i))); }
    void level(char side, uint64_t price, uint64_t shares, uint64_t count) {
        byte(uint8_t(side)); u64(price); u64(shares); u64(count);
    }
};

}  // namespace ttt
