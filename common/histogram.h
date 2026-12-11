// Log-linear latency histogram (HdrHistogram-lite). DD-08.
// Values < 16 get exact buckets; above that, each power of two is split into 16 sub-buckets,
// so relative error <= 1/16 (we report bucket midpoints, error <= ~3%).
// Counters are relaxed atomics written by a single owner thread, so a stats thread can read
// them concurrently without a data race (record() is still just a load + store).
#pragma once
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <string>

namespace ttt {

class Histogram {
public:
    static constexpr int kSub = 16;
    static constexpr int kSubBits = 4;
    static constexpr int kMaxBit = 44;  // values up to ~1.7e13 (4.8 hours in ns)
    static constexpr int kBuckets = (kMaxBit - kSubBits + 1) * kSub + kSub;

    static int bucket_of(uint64_t v) {
        if (v < kSub) return static_cast<int>(v);
        int msb = 63 - __builtin_clzll(v);
        if (msb > kMaxBit) return kBuckets - 1;
        int shift = msb - kSubBits;
        int sub = static_cast<int>((v >> shift) & (kSub - 1));
        return (msb - kSubBits + 1) * kSub + sub;
    }
    static uint64_t bucket_low(int b) {
        if (b < kSub) return static_cast<uint64_t>(b);
        int msb = b / kSub + kSubBits - 1;
        int sub = b % kSub;
        return (1ULL << msb) | (static_cast<uint64_t>(sub) << (msb - kSubBits));
    }
    static uint64_t bucket_width(int b) {
        if (b < kSub) return 1;
        int msb = b / kSub + kSubBits - 1;
        return 1ULL << (msb - kSubBits);
    }

    void record(uint64_t v) {
        auto& c = counts_[bucket_of(v)];
        c.store(c.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
        count_.store(count_.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
        if (v > max_.load(std::memory_order_relaxed)) max_.store(v, std::memory_order_relaxed);
        sum_.store(sum_.load(std::memory_order_relaxed) + v, std::memory_order_relaxed);
    }
    uint64_t count() const { return count_.load(std::memory_order_relaxed); }
    uint64_t max() const { return max_.load(std::memory_order_relaxed); }
    double mean() const { uint64_t c = count(); return c ? static_cast<double>(sum_.load(std::memory_order_relaxed)) / static_cast<double>(c) : 0.0; }

    // p in [0,100]. Returns the midpoint of the bucket containing the p-th percentile sample.
    uint64_t percentile(double p) const {
        uint64_t total = 0;
        uint64_t snap[kBuckets];
        for (int i = 0; i < kBuckets; ++i) { snap[i] = counts_[i].load(std::memory_order_relaxed); total += snap[i]; }
        if (total == 0) return 0;
        uint64_t rank = static_cast<uint64_t>(p / 100.0 * static_cast<double>(total));
        if (rank >= total) rank = total - 1;
        uint64_t seen = 0;
        for (int i = 0; i < kBuckets; ++i) {
            seen += snap[i];
            if (seen > rank) {
                uint64_t lo = bucket_low(i), w = bucket_width(i);
                uint64_t mid = lo + (w - 1) / 2;
                uint64_t mx = max();
                return mid > mx ? mx : mid;
            }
        }
        return max();
    }
    void merge(const Histogram& o) {
        for (int i = 0; i < kBuckets; ++i) {
            uint64_t v = o.counts_[i].load(std::memory_order_relaxed);
            if (v) counts_[i].store(counts_[i].load(std::memory_order_relaxed) + v, std::memory_order_relaxed);
        }
        count_.store(count() + o.count(), std::memory_order_relaxed);
        sum_.store(sum_.load(std::memory_order_relaxed) + o.sum_.load(std::memory_order_relaxed), std::memory_order_relaxed);
        if (o.max() > max()) max_.store(o.max(), std::memory_order_relaxed);
    }
    void reset() {
        for (auto& c : counts_) c.store(0, std::memory_order_relaxed);
        count_.store(0, std::memory_order_relaxed); max_.store(0, std::memory_order_relaxed);
        sum_.store(0, std::memory_order_relaxed);
    }
    // CSV: bucket_low,bucket_high,count (non-empty buckets only)
    std::string to_csv() const {
        std::string s = "low_ns,high_ns,count\n";
        char b[96];
        for (int i = 0; i < kBuckets; ++i) {
            uint64_t c = counts_[i].load(std::memory_order_relaxed);
            if (!c) continue;
            std::snprintf(b, sizeof b, "%llu,%llu,%llu\n", (unsigned long long)bucket_low(i),
                          (unsigned long long)(bucket_low(i) + bucket_width(i) - 1), (unsigned long long)c);
            s += b;
        }
        return s;
    }

private:
    std::atomic<uint64_t> counts_[kBuckets]{};
    std::atomic<uint64_t> count_{0}, max_{0}, sum_{0};
};

}  // namespace ttt
