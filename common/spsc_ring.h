// Lock-free single-producer single-consumer ring (Step 6.1).
//   DD-31 release/acquire only; DD-32 head/tail on separate cache lines;
//   DD-33 cached copy of the other side's index; DD-34 64-bit counters masked by N-1.
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace ttt {

template <class T, size_t N>
class SpscRing {
    static_assert((N & (N - 1)) == 0 && N >= 2, "N must be a power of two");
    static_assert(std::is_trivially_copyable_v<T>, "T must be trivially copyable");

public:
    // Producer side ------------------------------------------------------------------
    bool try_push(const T& v) {
        uint64_t h = head_.load(std::memory_order_relaxed);       // only I write head
        if (h - cached_tail_ == N) {                              // looks full?
            cached_tail_ = tail_.load(std::memory_order_acquire); // refresh my copy of tail
            if (h - cached_tail_ == N) return false;              // really full
        }
        slots_[h & (N - 1)] = v;                                  // write the data FIRST
        head_.store(h + 1, std::memory_order_release);            // THEN publish it
        return true;
    }
    // Consumer side ------------------------------------------------------------------
    bool try_pop(T& out) {
        uint64_t t = tail_.load(std::memory_order_relaxed);
        if (t == cached_head_) {
            cached_head_ = head_.load(std::memory_order_acquire);  // pairs with the release above
            if (t == cached_head_) return false;                   // empty
        }
        out = slots_[t & (N - 1)];
        tail_.store(t + 1, std::memory_order_release);             // slot may now be reused
        return true;
    }
    // Approximate (either side may call; for stats only).
    size_t size_approx() const {
        uint64_t h = head_.load(std::memory_order_acquire), t = tail_.load(std::memory_order_acquire);
        return h >= t ? static_cast<size_t>(h - t) : 0;
    }
    static constexpr size_t capacity() { return N; }
    void prefault() { std::memset(static_cast<void*>(slots_), 0, sizeof(slots_)); }

private:
    alignas(64) std::atomic<uint64_t> head_{0};
    alignas(64) uint64_t cached_tail_ = 0;   // producer-private
    alignas(64) std::atomic<uint64_t> tail_{0};
    alignas(64) uint64_t cached_head_ = 0;   // consumer-private
    alignas(64) T slots_[N];
};

}  // namespace ttt
