// Retransmit store (Step 3.3): the last N messages in two fixed rings:
//   * a byte arena holding message bytes back to back (a message never straddles the end;
//     we skip to the start instead),
//   * an index ring seq -> (absolute offset, length).
// Old messages are overwritten. We can serve exactly [oldest_seq(), next_seq() - 1].
#pragma once
#include <cstdint>
#include <cstring>
#include <memory>

namespace ttt::exch {

class RetransmitStore {
public:
    RetransmitStore(uint64_t max_msgs = 1 << 21, uint64_t arena_bytes = 96ull << 20)
        : n_(max_msgs), cap_(arena_bytes), idx_(std::make_unique<Entry[]>(max_msgs)), arena_(std::make_unique<uint8_t[]>(arena_bytes)) {}

    // Messages must be appended in sequence order, starting at `first_seq`.
    void reset(uint64_t first_seq) { first_ = first_seq; next_ = first_seq; written_ = 0; }

    void append(uint64_t seq, const uint8_t* msg, uint16_t len) {
        if (seq != next_) { reset(seq); }  // defensive: keep the ring contiguous
        uint64_t pos = written_ % cap_;
        if (pos + len > cap_) written_ += cap_ - pos;  // skip the tail; never straddle
        uint64_t off = written_;
        std::memcpy(arena_.get() + (off % cap_), msg, len);
        written_ += len;
        idx_[seq % n_] = Entry{off, len};
        ++next_;
    }
    uint64_t next_seq() const { return next_; }
    uint64_t oldest_seq() const {
        uint64_t lo = next_ > n_ ? next_ - n_ : first_;
        if (lo < first_) lo = first_;
        // Arena overwrite can invalidate more than the index ring does.
        while (lo < next_ && !arena_valid(idx_[lo % n_])) ++lo;
        return lo;
    }
    // Pointer to the stored bytes, or nullptr if seq is outside the window.
    const uint8_t* get(uint64_t seq, uint16_t& len) const {
        if (seq >= next_ || seq < first_ || (next_ > n_ && seq < next_ - n_)) return nullptr;
        const Entry& e = idx_[seq % n_];
        if (!arena_valid(e)) return nullptr;
        len = e.len;
        return arena_.get() + (e.off % cap_);
    }

private:
    struct Entry { uint64_t off; uint16_t len; };
    bool arena_valid(const Entry& e) const { return e.off + cap_ >= written_; }
    uint64_t n_, cap_;
    std::unique_ptr<Entry[]> idx_;
    std::unique_ptr<uint8_t[]> arena_;
    uint64_t first_ = 1, next_ = 1, written_ = 0;
};

}  // namespace ttt::exch
