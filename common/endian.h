// Big-endian (network byte order) load/store helpers, including 48-bit, plus ASCII
// alpha helpers. DD-04: always memcpy at fixed offsets, never reinterpret_cast.
#pragma once
#include <cassert>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace ttt {

inline uint16_t load_be16(const uint8_t* p) {
    uint16_t v; std::memcpy(&v, p, 2); return __builtin_bswap16(v);
}
inline uint32_t load_be32(const uint8_t* p) {
    uint32_t v; std::memcpy(&v, p, 4); return __builtin_bswap32(v);
}
inline uint64_t load_be64(const uint8_t* p) {
    uint64_t v; std::memcpy(&v, p, 8); return __builtin_bswap64(v);
}
// 48-bit: 2 high bytes + 4 low bytes. Cast before shifting (uint8_t promotes to int).
inline uint64_t load_be48(const uint8_t* p) {
    return (static_cast<uint64_t>(load_be16(p)) << 32) | static_cast<uint64_t>(load_be32(p + 2));
}

inline void store_be16(uint8_t* p, uint16_t v) { v = __builtin_bswap16(v); std::memcpy(p, &v, 2); }
inline void store_be32(uint8_t* p, uint32_t v) { v = __builtin_bswap32(v); std::memcpy(p, &v, 4); }
inline void store_be64(uint8_t* p, uint64_t v) { v = __builtin_bswap64(v); std::memcpy(p, &v, 8); }
inline void store_be48(uint8_t* p, uint64_t v) {
    assert(v < (1ULL << 48) && "48-bit field overflow");
    store_be16(p, static_cast<uint16_t>((v >> 32) & 0xFFFF));
    store_be32(p + 2, static_cast<uint32_t>(v & 0xFFFFFFFFULL));
}

// ASCII alpha: left-justified, right-padded with spaces.
inline void store_alpha(uint8_t* p, size_t len, std::string_view s) {
    size_t n = s.size() < len ? s.size() : len;
    std::memcpy(p, s.data(), n);
    std::memset(p + n, ' ', len - n);
}
// Returns a view with trailing spaces trimmed (points into the buffer).
inline std::string_view load_alpha(const uint8_t* p, size_t len) {
    while (len > 0 && p[len - 1] == ' ') --len;
    return {reinterpret_cast<const char*>(p), len};
}

}  // namespace ttt
