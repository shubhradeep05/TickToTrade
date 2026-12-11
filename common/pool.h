// Fixed-capacity object pool with an intrusive free list. Returns uint32_t indices (DD-09):
// half the size of pointers, can live in queues, easy to validate. Capacity fixed at start-up.
#pragma once
#include <cstdint>
#include <cstring>
#include <memory>

namespace ttt {

inline constexpr uint32_t kNone = 0xFFFFFFFFu;

template <class T>
class Pool {
public:
    explicit Pool(uint32_t capacity = 0) { init(capacity); }
    void init(uint32_t capacity) {
        cap_ = capacity;
        items_ = std::make_unique<T[]>(capacity);
        next_ = std::make_unique<uint32_t[]>(capacity);
        clear();
    }
    void clear() {
        for (uint32_t i = 0; i < cap_; ++i) next_[i] = (i + 1 < cap_) ? i + 1 : kNone;
        head_ = cap_ ? 0 : kNone;
        used_ = 0;
    }
    // Touch every page so first use does not page-fault (Step 8.3).
    void prefault() {
        if (cap_) std::memset(static_cast<void*>(items_.get()), 0, sizeof(T) * cap_);
    }
    uint32_t alloc() {
        if (head_ == kNone) return kNone;
        uint32_t i = head_;
        head_ = next_[i];
        next_[i] = kInUse;
        ++used_;
        return i;
    }
    // Double free (or freeing a never-allocated index) is ignored and counted: one compare that
    // protects the free list from corruption.
    bool free(uint32_t i) {
        if (i >= cap_ || next_[i] != kInUse) { ++bad_frees_; return false; }
        next_[i] = head_;
        head_ = i;
        --used_;
        return true;
    }
    uint64_t bad_frees() const { return bad_frees_; }
    bool valid(uint32_t i) const { return i < cap_ && next_[i] == kInUse; }
    T& operator[](uint32_t i) { return items_[i]; }
    const T& operator[](uint32_t i) const { return items_[i]; }
    uint32_t used() const { return used_; }
    uint32_t capacity() const { return cap_; }
    bool full() const { return head_ == kNone; }

private:
    static constexpr uint32_t kInUse = 0xFFFFFFFEu;
    std::unique_ptr<T[]> items_;
    std::unique_ptr<uint32_t[]> next_;
    uint32_t cap_ = 0, head_ = kNone, used_ = 0;
    uint64_t bad_frees_ = 0;
};

}  // namespace ttt
