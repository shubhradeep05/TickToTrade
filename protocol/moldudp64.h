// MoldUDP64 transport codec (Step 1.2). Packets never exceed 1,400 bytes (DD-13).
#pragma once
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>

#include "common/endian.h"

namespace ttt::mold {

constexpr size_t kHeaderLen = 20;
constexpr size_t kMaxPacket = 1400;
constexpr uint16_t kHeartbeat = 0;
constexpr uint16_t kEndOfSession = 0xFFFF;
constexpr size_t kRequestLen = 20;

struct Session {
    char c[10];
    static Session from(std::string_view s) { Session x; store_alpha(reinterpret_cast<uint8_t*>(x.c), 10, s); return x; }
    bool operator==(const Session& o) const { return std::memcmp(c, o.c, 10) == 0; }
    std::string str() const { return std::string(c, 10); }
    bool blank() const { for (char ch : c) if (ch != ' ' && ch != 0) return false; return true; }
};

class PacketBuilder {
public:
    void reset(const Session& s, uint64_t next_seq) { session_ = s; next_seq_ = next_seq; used_ = kHeaderLen; count_ = 0; }
    // False if the message would not fit (caller must finish() and retry).
    bool try_append(const uint8_t* msg, uint16_t len) {
        if (used_ + 2 + len > kMaxPacket || count_ == 0xFFFE) return false;
        store_be16(buf_ + used_, len);
        std::memcpy(buf_ + used_ + 2, msg, len);
        used_ += 2 + len; ++count_;
        return true;
    }
    bool empty() const { return count_ == 0; }
    uint16_t count() const { return count_; }
    uint64_t next_seq() const { return next_seq_; }        // seq of the next message appended after finish
    uint64_t packet_first_seq() const { return next_seq_; } // first seq of the packet being built
    // Writes the header and returns the packet. Advances next_seq by the message count.
    std::span<const uint8_t> finish() {
        write_header(next_seq_, count_);
        std::span<const uint8_t> out(buf_, used_);
        next_seq_ += count_;
        used_ = kHeaderLen; count_ = 0;
        return out;
    }
    std::span<const uint8_t> heartbeat() { write_header(next_seq_, kHeartbeat); return {buf_, kHeaderLen}; }
    std::span<const uint8_t> end_of_session() { write_header(next_seq_, kEndOfSession); return {buf_, kHeaderLen}; }
    const Session& session() const { return session_; }

private:
    void write_header(uint64_t seq, uint16_t count) {
        std::memcpy(buf_, session_.c, 10);
        store_be64(buf_ + 10, seq);
        store_be16(buf_ + 18, count);
    }
    Session session_{};
    uint64_t next_seq_ = 1;
    size_t used_ = kHeaderLen;
    uint16_t count_ = 0;
    uint8_t buf_[kMaxPacket];
};

// Parses a downstream packet. Every block length is validated against the remaining bytes.
struct PacketView {
    const uint8_t* data = nullptr;
    size_t len = 0;
    Session session{};
    uint64_t seq = 0;
    uint16_t count = 0;

    bool parse(const uint8_t* p, size_t n) {
        if (n < kHeaderLen) return false;
        data = p; len = n;
        std::memcpy(session.c, p, 10);
        seq = load_be64(p + 10);
        count = load_be16(p + 18);
        return true;
    }
    bool is_heartbeat() const { return count == kHeartbeat; }
    bool is_end_of_session() const { return count == kEndOfSession; }
    // f(seq, msg, len). Returns false (and stops) if a block length is impossible.
    template <class F>
    bool for_each(F&& f) const {
        if (count == kHeartbeat || count == kEndOfSession) return true;
        size_t off = kHeaderLen;
        for (uint16_t i = 0; i < count; ++i) {
            if (off + 2 > len) return false;
            uint16_t ml = load_be16(data + off);
            if (off + 2 + ml > len) return false;
            f(seq + i, data + off + 2, ml);
            off += 2 + ml;
        }
        return true;
    }
    // Validates all block lengths without visiting.
    bool valid() const { return for_each([](uint64_t, const uint8_t*, uint16_t) {}); }
};

struct Request {
    Session session{};
    uint64_t seq = 0;
    uint16_t count = 0;
};
inline size_t encode(const Request& r, uint8_t* o) {
    std::memcpy(o, r.session.c, 10);
    store_be64(o + 10, r.seq);
    store_be16(o + 18, r.count);
    return kRequestLen;
}
inline bool decode(const uint8_t* p, size_t n, Request& r) {
    if (n < kRequestLen) return false;
    std::memcpy(r.session.c, p, 10);
    r.seq = load_be64(p + 10);
    r.count = load_be16(p + 18);
    return true;
}

}  // namespace ttt::mold
