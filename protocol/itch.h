// Nasdaq TotalView-ITCH 5.0 codec (subset). Plain host-order structs, fixed-offset encode,
// templated visitor decode (DD-11). All lengths are static_assert'ed against the spec table.
// Also decodes 'F' (Add with MPID) and 'C' (Executed with price) so the same book builder can
// process real Nasdaq historical files (Step 10.5).
#pragma once
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>

#include "common/endian.h"

namespace ttt::itch {

struct Stock {
    char c[8];
    static Stock from(std::string_view s) { Stock k; store_alpha(reinterpret_cast<uint8_t*>(k.c), 8, s); return k; }
    std::string_view view() const { return load_alpha(reinterpret_cast<const uint8_t*>(c), 8); }
    std::string str() const { return std::string(view()); }
    bool operator==(const Stock& o) const { return std::memcmp(c, o.c, 8) == 0; }
};

struct Header { uint16_t locate = 0; uint16_t tracking = 0; uint64_t ts = 0; };

struct SystemEvent : Header {
    static constexpr char kType = 'S'; static constexpr size_t kLen = 12;
    char event_code = 'O';
};
struct StockDirectory : Header {
    static constexpr char kType = 'R'; static constexpr size_t kLen = 39;
    Stock stock{};
    char market_category = 'Q', financial_status = 'N';
    uint32_t round_lot = 100;
    char round_lots_only = 'N', issue_class = 'C';
    char issue_subtype[2] = {'Z', ' '};
    char authenticity = 'T', short_sale = 'N', ipo = 'N', luld_tier = '1', etp_flag = 'N';
    uint32_t etp_leverage = 0;
    char inverse = 'N';
};
struct AddOrder : Header {
    static constexpr char kType = 'A'; static constexpr size_t kLen = 36;
    uint64_t ref = 0; char side = 'B'; uint32_t shares = 0; Stock stock{}; uint32_t price = 0;
};
struct AddOrderMpid : AddOrder {
    static constexpr char kType = 'F'; static constexpr size_t kLen = 40;
    char attribution[4] = {' ', ' ', ' ', ' '};
};
struct OrderExecuted : Header {
    static constexpr char kType = 'E'; static constexpr size_t kLen = 31;
    uint64_t ref = 0; uint32_t shares = 0; uint64_t match = 0;
};
struct OrderExecutedWithPrice : OrderExecuted {
    static constexpr char kType = 'C'; static constexpr size_t kLen = 36;
    char printable = 'Y'; uint32_t price = 0;
};
struct OrderCancel : Header {
    static constexpr char kType = 'X'; static constexpr size_t kLen = 23;
    uint64_t ref = 0; uint32_t shares = 0;
};
struct OrderDelete : Header {
    static constexpr char kType = 'D'; static constexpr size_t kLen = 19;
    uint64_t ref = 0;
};
struct OrderReplace : Header {
    static constexpr char kType = 'U'; static constexpr size_t kLen = 35;
    uint64_t orig_ref = 0, new_ref = 0; uint32_t shares = 0; uint32_t price = 0;
};
struct Trade : Header {
    static constexpr char kType = 'P'; static constexpr size_t kLen = 44;
    uint64_t ref = 0; char side = 'B'; uint32_t shares = 0; Stock stock{}; uint32_t price = 0; uint64_t match = 0;
};

static_assert(SystemEvent::kLen == 12 && StockDirectory::kLen == 39 && AddOrder::kLen == 36 &&
              AddOrderMpid::kLen == 40 && OrderExecuted::kLen == 31 && OrderExecutedWithPrice::kLen == 36 &&
              OrderCancel::kLen == 23 && OrderDelete::kLen == 19 && OrderReplace::kLen == 35 && Trade::kLen == 44);

constexpr size_t kMaxLen = 44;  // longest message we encode

// ---- encode ---------------------------------------------------------------------------
namespace detail {
inline void put_header(uint8_t* o, char type, const Header& h) {
    o[0] = static_cast<uint8_t>(type);
    store_be16(o + 1, h.locate);
    store_be16(o + 3, h.tracking);
    store_be48(o + 5, h.ts);
}
inline Header get_header(const uint8_t* p) { return {load_be16(p + 1), load_be16(p + 3), load_be48(p + 5)}; }
inline void put_stock(uint8_t* o, const Stock& s) { std::memcpy(o, s.c, 8); }
inline Stock get_stock(const uint8_t* p) { Stock s; std::memcpy(s.c, p, 8); return s; }
}  // namespace detail

inline size_t encode(const SystemEvent& m, uint8_t* o) {
    detail::put_header(o, 'S', m); o[11] = static_cast<uint8_t>(m.event_code); return SystemEvent::kLen;
}
inline size_t encode(const StockDirectory& m, uint8_t* o) {
    detail::put_header(o, 'R', m);
    detail::put_stock(o + 11, m.stock);
    o[19] = uint8_t(m.market_category); o[20] = uint8_t(m.financial_status);
    store_be32(o + 21, m.round_lot);
    o[25] = uint8_t(m.round_lots_only); o[26] = uint8_t(m.issue_class);
    o[27] = uint8_t(m.issue_subtype[0]); o[28] = uint8_t(m.issue_subtype[1]);
    o[29] = uint8_t(m.authenticity); o[30] = uint8_t(m.short_sale); o[31] = uint8_t(m.ipo);
    o[32] = uint8_t(m.luld_tier); o[33] = uint8_t(m.etp_flag);
    store_be32(o + 34, m.etp_leverage);
    o[38] = uint8_t(m.inverse);
    return StockDirectory::kLen;
}
inline size_t encode(const AddOrder& m, uint8_t* o) {
    detail::put_header(o, 'A', m);
    store_be64(o + 11, m.ref); o[19] = uint8_t(m.side); store_be32(o + 20, m.shares);
    detail::put_stock(o + 24, m.stock); store_be32(o + 32, m.price);
    return AddOrder::kLen;
}
inline size_t encode(const AddOrderMpid& m, uint8_t* o) {
    encode(static_cast<const AddOrder&>(m), o);
    o[0] = 'F'; std::memcpy(o + 36, m.attribution, 4);
    return AddOrderMpid::kLen;
}
inline size_t encode(const OrderExecuted& m, uint8_t* o) {
    detail::put_header(o, 'E', m);
    store_be64(o + 11, m.ref); store_be32(o + 19, m.shares); store_be64(o + 23, m.match);
    return OrderExecuted::kLen;
}
inline size_t encode(const OrderExecutedWithPrice& m, uint8_t* o) {
    encode(static_cast<const OrderExecuted&>(m), o);
    o[0] = 'C'; o[31] = uint8_t(m.printable); store_be32(o + 32, m.price);
    return OrderExecutedWithPrice::kLen;
}
inline size_t encode(const OrderCancel& m, uint8_t* o) {
    detail::put_header(o, 'X', m); store_be64(o + 11, m.ref); store_be32(o + 19, m.shares);
    return OrderCancel::kLen;
}
inline size_t encode(const OrderDelete& m, uint8_t* o) {
    detail::put_header(o, 'D', m); store_be64(o + 11, m.ref);
    return OrderDelete::kLen;
}
inline size_t encode(const OrderReplace& m, uint8_t* o) {
    detail::put_header(o, 'U', m);
    store_be64(o + 11, m.orig_ref); store_be64(o + 19, m.new_ref);
    store_be32(o + 27, m.shares); store_be32(o + 31, m.price);
    return OrderReplace::kLen;
}
inline size_t encode(const Trade& m, uint8_t* o) {
    detail::put_header(o, 'P', m);
    store_be64(o + 11, m.ref); o[19] = uint8_t(m.side); store_be32(o + 20, m.shares);
    detail::put_stock(o + 24, m.stock); store_be32(o + 32, m.price); store_be64(o + 36, m.match);
    return Trade::kLen;
}

// ---- decode (visitor) -----------------------------------------------------------------
// Handler may implement any subset of on(const T&) and on_unknown(const uint8_t*, size_t).
// Returns bytes consumed; 0 if too short or unknown type.
template <class H, class M>
inline void dispatch(H& h, const M& m) {
    if constexpr (requires { h.on(m); }) h.on(m);
}

template <class H>
inline size_t decode(const uint8_t* p, size_t len, H& h) {
    using namespace detail;
    if (len < 1) return 0;
    switch (p[0]) {
        case 'S': {
            if (len < SystemEvent::kLen) break;
            SystemEvent m; static_cast<Header&>(m) = get_header(p); m.event_code = char(p[11]);
            dispatch(h, m); return SystemEvent::kLen;
        }
        case 'R': {
            if (len < StockDirectory::kLen) break;
            StockDirectory m; static_cast<Header&>(m) = get_header(p);
            m.stock = get_stock(p + 11); m.market_category = char(p[19]); m.financial_status = char(p[20]);
            m.round_lot = load_be32(p + 21); m.round_lots_only = char(p[25]); m.issue_class = char(p[26]);
            m.issue_subtype[0] = char(p[27]); m.issue_subtype[1] = char(p[28]); m.authenticity = char(p[29]);
            m.short_sale = char(p[30]); m.ipo = char(p[31]); m.luld_tier = char(p[32]); m.etp_flag = char(p[33]);
            m.etp_leverage = load_be32(p + 34); m.inverse = char(p[38]);
            dispatch(h, m); return StockDirectory::kLen;
        }
        case 'A': case 'F': {
            if (len < AddOrder::kLen) break;
            AddOrder a; static_cast<Header&>(a) = get_header(p);
            a.ref = load_be64(p + 11); a.side = char(p[19]); a.shares = load_be32(p + 20);
            a.stock = get_stock(p + 24); a.price = load_be32(p + 32);
            if (p[0] == 'A') { dispatch(h, a); return AddOrder::kLen; }
            if (len < AddOrderMpid::kLen) break;
            AddOrderMpid f; static_cast<AddOrder&>(f) = a; std::memcpy(f.attribution, p + 36, 4);
            if constexpr (requires { h.on(f); }) h.on(f); else dispatch(h, a);  // F is an A for book purposes
            return AddOrderMpid::kLen;
        }
        case 'E': case 'C': {
            if (len < OrderExecuted::kLen) break;
            OrderExecuted e; static_cast<Header&>(e) = get_header(p);
            e.ref = load_be64(p + 11); e.shares = load_be32(p + 19); e.match = load_be64(p + 23);
            if (p[0] == 'E') { dispatch(h, e); return OrderExecuted::kLen; }
            if (len < OrderExecutedWithPrice::kLen) break;
            OrderExecutedWithPrice c; static_cast<OrderExecuted&>(c) = e;
            c.printable = char(p[31]); c.price = load_be32(p + 32);
            if constexpr (requires { h.on(c); }) h.on(c); else dispatch(h, e);
            return OrderExecutedWithPrice::kLen;
        }
        case 'X': {
            if (len < OrderCancel::kLen) break;
            OrderCancel m; static_cast<Header&>(m) = get_header(p);
            m.ref = load_be64(p + 11); m.shares = load_be32(p + 19);
            dispatch(h, m); return OrderCancel::kLen;
        }
        case 'D': {
            if (len < OrderDelete::kLen) break;
            OrderDelete m; static_cast<Header&>(m) = get_header(p); m.ref = load_be64(p + 11);
            dispatch(h, m); return OrderDelete::kLen;
        }
        case 'U': {
            if (len < OrderReplace::kLen) break;
            OrderReplace m; static_cast<Header&>(m) = get_header(p);
            m.orig_ref = load_be64(p + 11); m.new_ref = load_be64(p + 19);
            m.shares = load_be32(p + 27); m.price = load_be32(p + 31);
            dispatch(h, m); return OrderReplace::kLen;
        }
        case 'P': {
            if (len < Trade::kLen) break;
            Trade m; static_cast<Header&>(m) = get_header(p);
            m.ref = load_be64(p + 11); m.side = char(p[19]); m.shares = load_be32(p + 20);
            m.stock = get_stock(p + 24); m.price = load_be32(p + 32); m.match = load_be64(p + 36);
            dispatch(h, m); return Trade::kLen;
        }
        default: break;
    }
    if constexpr (requires { h.on_unknown(p, len); }) h.on_unknown(p, len);
    return 0;
}

// Prices: 4 implied decimals. $123.45 -> 1234500.
constexpr int64_t kPriceScale = 10000;
constexpr int64_t kTick = 100;  // $0.01
inline std::string price_str(int64_t px) {
    char b[32];
    std::snprintf(b, sizeof b, "%s%lld.%02lld", px < 0 ? "-" : "", (long long)(std::llabs(px) / kPriceScale),
                  (long long)((std::llabs(px) % kPriceScale) / 100));
    return b;
}

}  // namespace ttt::itch
