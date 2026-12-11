// OUCH-lite: fixed-length order-entry messages modelled on Nasdaq OUCH 4.2 (DD-14).
// Simplified from OUCH 4.2, NOT byte-compatible with production OUCH.
#pragma once
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#include "common/endian.h"
#include "protocol/itch.h"

namespace ttt::ouch {

struct Token {
    char c[14];
    static Token from(std::string_view s) { Token t; store_alpha(reinterpret_cast<uint8_t*>(t.c), 14, s); return t; }
    std::string_view view() const { return load_alpha(reinterpret_cast<const uint8_t*>(c), 14); }
    std::string str() const { return std::string(view()); }
    bool operator==(const Token& o) const { return std::memcmp(c, o.c, 14) == 0; }
    bool operator<(const Token& o) const { return std::memcmp(c, o.c, 14) < 0; }
    uint64_t hash() const {  // FNV-1a
        uint64_t h = 1469598103934665603ULL;
        for (char ch : c) { h ^= uint8_t(ch); h *= 1099511628211ULL; }
        return h;
    }
};
struct TokenHash { size_t operator()(const Token& t) const { return t.hash(); } };

constexpr uint32_t kTifIoc = 0;
constexpr uint32_t kTifDay = 99999;

// Inbound ---------------------------------------------------------------------------------
struct EnterOrder {
    static constexpr char kType = 'O'; static constexpr size_t kLen = 36;
    Token token{}; char side = 'B'; uint32_t shares = 0; itch::Stock stock{}; uint32_t price = 0; uint32_t tif = kTifDay;
};
struct CancelOrder {
    static constexpr char kType = 'X'; static constexpr size_t kLen = 19;
    Token token{}; uint32_t shares = 0;  // new intended total size; 0 = cancel all
};
struct ReplaceOrder {
    static constexpr char kType = 'U'; static constexpr size_t kLen = 37;
    Token existing{}; Token replacement{}; uint32_t shares = 0; uint32_t price = 0;
};

// Outbound --------------------------------------------------------------------------------
struct SystemEvent {
    static constexpr char kType = 'S'; static constexpr size_t kLen = 10;
    uint64_t ts = 0; char code = 'S';
};
struct Accepted {
    static constexpr char kType = 'A'; static constexpr size_t kLen = 53;
    uint64_t ts = 0; Token token{}; char side = 'B'; uint32_t shares = 0; itch::Stock stock{}; uint32_t price = 0;
    uint32_t tif = kTifDay; uint64_t ref = 0; char state = 'L';
};
struct Replaced : Accepted {
    static constexpr char kType = 'U'; static constexpr size_t kLen = 67;
    Token previous{};
};
struct Executed {
    static constexpr char kType = 'E'; static constexpr size_t kLen = 40;
    uint64_t ts = 0; Token token{}; uint32_t shares = 0; uint32_t price = 0; char liquidity = 'A'; uint64_t match = 0;
};
struct Canceled {
    static constexpr char kType = 'C'; static constexpr size_t kLen = 28;
    uint64_t ts = 0; Token token{}; uint32_t decrement = 0; char reason = 'U';
};
struct Rejected {
    static constexpr char kType = 'J'; static constexpr size_t kLen = 24;
    uint64_t ts = 0; Token token{}; char reason = 'S';
};

static_assert(EnterOrder::kLen == 36 && CancelOrder::kLen == 19 && ReplaceOrder::kLen == 37 && SystemEvent::kLen == 10 &&
              Accepted::kLen == 53 && Replaced::kLen == 67 && Executed::kLen == 40 && Canceled::kLen == 28 &&
              Rejected::kLen == 24);
constexpr size_t kMaxLen = 67;

inline void put_token(uint8_t* o, const Token& t) { std::memcpy(o, t.c, 14); }
inline Token get_token(const uint8_t* p) { Token t; std::memcpy(t.c, p, 14); return t; }
inline void put_stock(uint8_t* o, const itch::Stock& s) { std::memcpy(o, s.c, 8); }
inline itch::Stock get_stock(const uint8_t* p) { itch::Stock s; std::memcpy(s.c, p, 8); return s; }

inline size_t encode(const EnterOrder& m, uint8_t* o) {
    o[0] = 'O'; put_token(o + 1, m.token); o[15] = uint8_t(m.side); store_be32(o + 16, m.shares);
    put_stock(o + 20, m.stock); store_be32(o + 28, m.price); store_be32(o + 32, m.tif);
    return EnterOrder::kLen;
}
inline size_t encode(const CancelOrder& m, uint8_t* o) {
    o[0] = 'X'; put_token(o + 1, m.token); store_be32(o + 15, m.shares); return CancelOrder::kLen;
}
inline size_t encode(const ReplaceOrder& m, uint8_t* o) {
    o[0] = 'U'; put_token(o + 1, m.existing); put_token(o + 15, m.replacement);
    store_be32(o + 29, m.shares); store_be32(o + 33, m.price);
    return ReplaceOrder::kLen;
}
inline size_t encode(const SystemEvent& m, uint8_t* o) {
    o[0] = 'S'; store_be64(o + 1, m.ts); o[9] = uint8_t(m.code); return SystemEvent::kLen;
}
inline void encode_accepted_body(const Accepted& m, uint8_t* o) {
    store_be64(o + 1, m.ts); put_token(o + 9, m.token); o[23] = uint8_t(m.side); store_be32(o + 24, m.shares);
    put_stock(o + 28, m.stock); store_be32(o + 36, m.price); store_be32(o + 40, m.tif); store_be64(o + 44, m.ref);
    o[52] = uint8_t(m.state);
}
inline size_t encode(const Accepted& m, uint8_t* o) { o[0] = 'A'; encode_accepted_body(m, o); return Accepted::kLen; }
inline size_t encode(const Replaced& m, uint8_t* o) {
    o[0] = 'U'; encode_accepted_body(m, o); put_token(o + 53, m.previous); return Replaced::kLen;
}
inline size_t encode(const Executed& m, uint8_t* o) {
    o[0] = 'E'; store_be64(o + 1, m.ts); put_token(o + 9, m.token); store_be32(o + 23, m.shares);
    store_be32(o + 27, m.price); o[31] = uint8_t(m.liquidity); store_be64(o + 32, m.match);
    return Executed::kLen;
}
inline size_t encode(const Canceled& m, uint8_t* o) {
    o[0] = 'C'; store_be64(o + 1, m.ts); put_token(o + 9, m.token); store_be32(o + 23, m.decrement);
    o[27] = uint8_t(m.reason); return Canceled::kLen;
}
inline size_t encode(const Rejected& m, uint8_t* o) {
    o[0] = 'J'; store_be64(o + 1, m.ts); put_token(o + 9, m.token); o[23] = uint8_t(m.reason); return Rejected::kLen;
}

template <class H, class M>
inline void dispatch(H& h, const M& m) { if constexpr (requires { h.on(m); }) h.on(m); }

// Client -> exchange messages. Returns bytes consumed or 0.
template <class H>
inline size_t decode_inbound(const uint8_t* p, size_t len, H& h) {
    if (len < 1) return 0;
    switch (p[0]) {
        case 'O': {
            if (len < EnterOrder::kLen) return 0;
            EnterOrder m; m.token = get_token(p + 1); m.side = char(p[15]); m.shares = load_be32(p + 16);
            m.stock = get_stock(p + 20); m.price = load_be32(p + 28); m.tif = load_be32(p + 32);
            dispatch(h, m); return EnterOrder::kLen;
        }
        case 'X': {
            if (len < CancelOrder::kLen) return 0;
            CancelOrder m; m.token = get_token(p + 1); m.shares = load_be32(p + 15);
            dispatch(h, m); return CancelOrder::kLen;
        }
        case 'U': {
            if (len < ReplaceOrder::kLen) return 0;
            ReplaceOrder m; m.existing = get_token(p + 1); m.replacement = get_token(p + 15);
            m.shares = load_be32(p + 29); m.price = load_be32(p + 33);
            dispatch(h, m); return ReplaceOrder::kLen;
        }
        default: return 0;
    }
}

inline void decode_accepted_body(const uint8_t* p, Accepted& m) {
    m.ts = load_be64(p + 1); m.token = get_token(p + 9); m.side = char(p[23]); m.shares = load_be32(p + 24);
    m.stock = get_stock(p + 28); m.price = load_be32(p + 36); m.tif = load_be32(p + 40); m.ref = load_be64(p + 44);
    m.state = char(p[52]);
}

// Exchange -> client messages.
template <class H>
inline size_t decode_outbound(const uint8_t* p, size_t len, H& h) {
    if (len < 1) return 0;
    switch (p[0]) {
        case 'S': {
            if (len < SystemEvent::kLen) return 0;
            SystemEvent m; m.ts = load_be64(p + 1); m.code = char(p[9]);
            dispatch(h, m); return SystemEvent::kLen;
        }
        case 'A': {
            if (len < Accepted::kLen) return 0;
            Accepted m; decode_accepted_body(p, m); dispatch(h, m); return Accepted::kLen;
        }
        case 'U': {
            if (len < Replaced::kLen) return 0;
            Replaced m; decode_accepted_body(p, m); m.previous = get_token(p + 53);
            dispatch(h, m); return Replaced::kLen;
        }
        case 'E': {
            if (len < Executed::kLen) return 0;
            Executed m; m.ts = load_be64(p + 1); m.token = get_token(p + 9); m.shares = load_be32(p + 23);
            m.price = load_be32(p + 27); m.liquidity = char(p[31]); m.match = load_be64(p + 32);
            dispatch(h, m); return Executed::kLen;
        }
        case 'C': {
            if (len < Canceled::kLen) return 0;
            Canceled m; m.ts = load_be64(p + 1); m.token = get_token(p + 9); m.decrement = load_be32(p + 23);
            m.reason = char(p[27]); dispatch(h, m); return Canceled::kLen;
        }
        case 'J': {
            if (len < Rejected::kLen) return 0;
            Rejected m; m.ts = load_be64(p + 1); m.token = get_token(p + 9); m.reason = char(p[23]);
            dispatch(h, m); return Rejected::kLen;
        }
        default: return 0;
    }
}

}  // namespace ttt::ouch
