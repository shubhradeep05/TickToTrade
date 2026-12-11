// Token-bucket rate limiter in integer arithmetic. Tokens are stored scaled by 1e9 so that
// refill = elapsed_ns * rate (tokens/s) needs no division.
#pragma once
#include <cstdint>

namespace ttt {

class TokenBucket {
public:
    TokenBucket() = default;
    TokenBucket(uint64_t rate_per_s, uint64_t burst, uint64_t now_ns) { init(rate_per_s, burst, now_ns); }
    void init(uint64_t rate_per_s, uint64_t burst, uint64_t now_ns) {
        rate_ = rate_per_s; cap_ = burst * kScale; tokens_ = cap_; last_ = now_ns;
    }
    void refill(uint64_t now_ns) {
        if (now_ns <= last_) return;
        uint64_t elapsed = now_ns - last_;
        last_ = now_ns;
        // Clamp so the multiply cannot overflow; a full refill is all we can ever gain.
        uint64_t full_ns = rate_ ? (cap_ / rate_ + 1) : 0;
        if (elapsed > full_ns) { tokens_ = cap_; return; }
        tokens_ += elapsed * rate_;
        if (tokens_ > cap_) tokens_ = cap_;
    }
    bool try_take(uint64_t now_ns, uint64_t n = 1) {
        refill(now_ns);
        uint64_t need = n * kScale;
        if (tokens_ < need) return false;
        tokens_ -= need;
        return true;
    }
    uint64_t tokens() const { return tokens_ / kScale; }

private:
    static constexpr uint64_t kScale = 1000000000ULL;
    uint64_t rate_ = 0, cap_ = 0, tokens_ = 0, last_ = 0;
};

}  // namespace ttt
