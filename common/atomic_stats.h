// Per-thread named counters (single writer: the owning thread; any reader: the stats thread).
// Writes are relaxed load+store (no locked RMW instruction), per Step 6.6.
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace ttt {

class AtomicStats {
public:
    explicit AtomicStats(size_t cap = 256) : cap_(cap), v_(std::make_unique<std::atomic<uint64_t>[]>(cap)) {
        for (size_t i = 0; i < cap; ++i) v_[i].store(0, std::memory_order_relaxed);
    }
    int add(const std::string& name) { if (names_.size() >= cap_) return -1; names_.push_back(name); return int(names_.size() - 1); }
    void set(int i, uint64_t x) { if (i >= 0) v_[i].store(x, std::memory_order_relaxed); }
    void set_i(int i, int64_t x) { set(i, static_cast<uint64_t>(x)); }
    void inc(int i, uint64_t d = 1) { if (i >= 0) v_[i].store(v_[i].load(std::memory_order_relaxed) + d, std::memory_order_relaxed); }
    uint64_t get(int i) const { return i >= 0 ? v_[i].load(std::memory_order_relaxed) : 0; }
    size_t size() const { return names_.size(); }
    const std::string& name(size_t i) const { return names_[i]; }
private:
    size_t cap_;
    std::unique_ptr<std::atomic<uint64_t>[]> v_;
    std::vector<std::string> names_;
};

}  // namespace ttt
