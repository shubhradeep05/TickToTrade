// SoupBinTCP session-layer codec (Step 1.3). Packet = Length(2, BE, bytes after this field)
// + Type(1) + payload. FrameReader turns a TCP byte stream back into packets, whatever the
// chunking.
#pragma once
#include <cstdint>
#include <cstring>
#include <string_view>

#include "common/endian.h"

namespace ttt::soup {

constexpr size_t kMaxPayload = 2048;  // larger declared length = protocol error -> disconnect
constexpr size_t kLoginLen = 2 + 1 + 6 + 10 + 10 + 20;  // 49 bytes on the wire

// ASCII numeric field: right-justified, space-padded.
inline void format_ascii_u64(uint8_t* p, size_t len, uint64_t v) {
    std::memset(p, ' ', len);
    size_t i = len;
    do { p[--i] = uint8_t('0' + v % 10); v /= 10; } while (v && i > 0);
}
inline uint64_t parse_ascii_u64(const uint8_t* p, size_t len, bool* ok = nullptr) {
    uint64_t v = 0; bool digits = false, good = true;
    for (size_t i = 0; i < len; ++i) {
        uint8_t c = p[i];
        if (c == ' ') { if (digits) good = false; continue; }  // only leading spaces allowed
        if (c < '0' || c > '9') { good = false; break; }
        v = v * 10 + (c - '0'); digits = true;
    }
    if (ok) *ok = good;
    return v;
}

inline size_t put_header(uint8_t* o, char type, size_t payload_len) {
    store_be16(o, static_cast<uint16_t>(payload_len + 1));
    o[2] = static_cast<uint8_t>(type);
    return 3;
}

struct LoginRequest {
    char user[6]; char pass[10]; char session[10]; uint64_t seq;
};
inline size_t encode_login(uint8_t* o, std::string_view user, std::string_view pass, std::string_view session,
                           uint64_t seq) {
    put_header(o, 'L', 46);
    store_alpha(o + 3, 6, user); store_alpha(o + 9, 10, pass); store_alpha(o + 19, 10, session);
    format_ascii_u64(o + 29, 20, seq);
    return 49;
}
inline bool decode_login(const uint8_t* payload, size_t len, LoginRequest& r) {
    if (len < 46) return false;
    std::memcpy(r.user, payload, 6); std::memcpy(r.pass, payload + 6, 10); std::memcpy(r.session, payload + 16, 10);
    bool ok; r.seq = parse_ascii_u64(payload + 26, 20, &ok);
    return ok;
}
inline size_t encode_login_accepted(uint8_t* o, const char session[10], uint64_t next_seq) {
    put_header(o, 'A', 30);
    std::memcpy(o + 3, session, 10);
    format_ascii_u64(o + 13, 20, next_seq);
    return 33;
}
inline size_t encode_login_rejected(uint8_t* o, char reason) { put_header(o, 'J', 1); o[3] = uint8_t(reason); return 4; }
inline size_t encode_sequenced(uint8_t* o, const uint8_t* msg, size_t len) {
    put_header(o, 'S', len); std::memcpy(o + 3, msg, len); return 3 + len;
}
inline size_t encode_unsequenced(uint8_t* o, const uint8_t* msg, size_t len) {
    put_header(o, 'U', len); std::memcpy(o + 3, msg, len); return 3 + len;
}
inline size_t encode_simple(uint8_t* o, char type) { return put_header(o, type, 0); }  // H R Z O
inline size_t encode_debug(uint8_t* o, std::string_view text) {
    put_header(o, '+', text.size()); std::memcpy(o + 3, text.data(), text.size()); return 3 + text.size();
}

// Fixed input buffer. Usage: recv into write_ptr()/write_space(), commit(n), process(h).
// Handler: void on_packet(char type, const uint8_t* payload, size_t len).
template <size_t kBuf = 65536>
class FrameReader {
public:
    uint8_t* write_ptr() { return buf_ + end_; }
    size_t write_space() const { return kBuf - end_; }
    void commit(size_t n) { end_ += n; }
    void reset() { begin_ = end_ = 0; error_ = false; }
    bool error() const { return error_; }
    size_t buffered() const { return end_ - begin_; }

    // Returns false on protocol error (caller disconnects).
    template <class H>
    bool process(H& h) {
        while (!error_ && end_ - begin_ >= 2) {
            uint16_t L = load_be16(buf_ + begin_);
            if (L == 0 || L > kMaxPayload + 1) { error_ = true; return false; }
            if (end_ - begin_ < 2u + L) break;
            const uint8_t* pkt = buf_ + begin_ + 2;
            begin_ += 2u + L;
            h.on_packet(static_cast<char>(pkt[0]), pkt + 1, static_cast<size_t>(L - 1));
        }
        if (begin_ == end_) begin_ = end_ = 0;
        else if (begin_ > kBuf / 2) {  // compact
            std::memmove(buf_, buf_ + begin_, end_ - begin_);
            end_ -= begin_; begin_ = 0;
        }
        return !error_;
    }
    // Convenience for tests and in-memory sources.
    template <class H>
    bool feed(const uint8_t* p, size_t n, H& h) {
        while (n > 0) {
            if (write_space() == 0) {
                if (begin_ > 0) { std::memmove(buf_, buf_ + begin_, end_ - begin_); end_ -= begin_; begin_ = 0; }
                else { error_ = true; return false; }
            }
            size_t k = n < write_space() ? n : write_space();
            std::memcpy(write_ptr(), p, k); commit(k); p += k; n -= k;
            if (!process(h)) return false;
        }
        return true;
    }

private:
    uint8_t buf_[kBuf];
    size_t begin_ = 0, end_ = 0;
    bool error_ = false;
};

}  // namespace ttt::soup
