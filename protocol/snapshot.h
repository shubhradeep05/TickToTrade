// GLIMPSE-like snapshot protocol (§3.5). After SoupBinTCP login the server sends, as
// sequenced data: ITCH R per symbol, ITCH A per resting order (priority order), then
// Snapshot End 'G' carrying the first live MoldUDP64 sequence NOT contained in the snapshot,
// then End of Session 'Z'.
#pragma once
#include <cstdint>

#include "protocol/soupbintcp.h"

namespace ttt::snap {

constexpr char kSnapshotEnd = 'G';
constexpr size_t kSnapshotEndLen = 21;

inline size_t encode_end(uint8_t* o, uint64_t next_seq) {
    o[0] = uint8_t(kSnapshotEnd);
    soup::format_ascii_u64(o + 1, 20, next_seq);
    return kSnapshotEndLen;
}
inline bool decode_end(const uint8_t* p, size_t len, uint64_t& next_seq) {
    if (len < kSnapshotEndLen || p[0] != uint8_t(kSnapshotEnd)) return false;
    bool ok; next_seq = soup::parse_ascii_u64(p + 1, 20, &ok);
    return ok;
}

}  // namespace ttt::snap
