// Open addressing hash map uint64_t -> uint32_t with linear probing and backward-shift
// deletion. Fixed power-of-two capacity chosen at start-up; never rehashes (DD-09).
// insert() returns false when the load limit is reached: caller must reject + alarm.
#pragma once
#include <cstdint>
#include <cstring>
#include <memory>

namespace ttt {

class FlatHashMap {
public:
    static constexpr uint64_t kEmpty = 0xFFFFFFFFFFFFFFFFULL;  // reserved key
    static constexpr uint32_t kNotFound = 0xFFFFFFFFu;

    explicit FlatHashMap(uint64_t min_capacity = 16) { init(min_capacity); }
    void init(uint64_t min_capacity) {
        cap_ = 16;
        while (cap_ < min_capacity) cap_ <<= 1;
        mask_ = cap_ - 1;
        max_size_ = cap_ - cap_ / 4;  // 75% load limit
        slots_ = std::make_unique<Slot[]>(cap_);
        clear();
    }
    void clear() {
        for (uint64_t i = 0; i < cap_; ++i) slots_[i].key = kEmpty;
        size_ = 0;
    }
    static uint64_t hash(uint64_t k) {  // splitmix64 finaliser
        k ^= k >> 30; k *= 0xbf58476d1ce4e5b9ULL;
        k ^= k >> 27; k *= 0x94d049bb133111ebULL;
        k ^= k >> 31; return k;
    }
    // Insert or overwrite. False if the table is at its load limit.
    bool insert(uint64_t key, uint32_t value) {
        uint64_t i = hash(key) & mask_;
        while (true) {
            Slot& s = slots_[i];
            if (s.key == key) { s.value = value; return true; }
            if (s.key == kEmpty) {
                if (size_ >= max_size_) return false;
                s.key = key; s.value = value; ++size_; return true;
            }
            i = (i + 1) & mask_;
        }
    }
    uint32_t find(uint64_t key) const {
        uint64_t i = hash(key) & mask_;
        while (true) {
            const Slot& s = slots_[i];
            if (s.key == key) return s.value;
            if (s.key == kEmpty) return kNotFound;
            i = (i + 1) & mask_;
        }
    }
    void prefetch(uint64_t key) const { __builtin_prefetch(&slots_[hash(key) & mask_]); }
    bool erase(uint64_t key) {
        uint64_t i = hash(key) & mask_;
        while (true) {
            Slot& s = slots_[i];
            if (s.key == kEmpty) return false;
            if (s.key == key) break;
            i = (i + 1) & mask_;
        }
        // Backward-shift deletion: pull later entries of the probe chain back into the hole.
        uint64_t hole = i, j = i;
        while (true) {
            j = (j + 1) & mask_;
            Slot& s = slots_[j];
            if (s.key == kEmpty) break;
            uint64_t home = hash(s.key) & mask_;
            // Move s into hole if its home is not in (hole, j] cyclically.
            bool in_range = (hole <= j) ? (home > hole && home <= j) : (home > hole || home <= j);
            if (!in_range) { slots_[hole] = s; hole = j; }
        }
        slots_[hole].key = kEmpty;
        --size_;
        return true;
    }
    uint64_t size() const { return size_; }
    uint64_t capacity() const { return cap_; }
    uint64_t max_size() const { return max_size_; }
    template <class F> void for_each(F&& f) const {
        for (uint64_t i = 0; i < cap_; ++i) if (slots_[i].key != kEmpty) f(slots_[i].key, slots_[i].value);
    }

private:
    struct Slot { uint64_t key; uint32_t value; };
    std::unique_ptr<Slot[]> slots_;
    uint64_t cap_ = 0, mask_ = 0, size_ = 0, max_size_ = 0;
};

}  // namespace ttt
