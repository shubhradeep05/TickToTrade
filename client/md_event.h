// Normalized market-data event (DD-12): T1 decodes ITCH once at the edge; T2 never sees bytes.
// Exactly one cache line so it moves through the SPSC ring as a single 64-byte copy.
#pragma once
#include <cstdint>
#include <cstring>

#include "protocol/itch.h"

namespace ttt::client {

enum class MdKind : uint8_t {
    None, Add, Exec, Cancel, Delete, Replace,  // book messages
    Reset,                                     // drop all books (session change / snapshot start)
    State,                                     // feed state changed: shares=state, price=stale
    SnapshotDone,                              // snapshot loaded (seq = first live seq)
    System,                                    // ITCH system event (side = code)
    Directory                                  // stock directory (locate <-> name), ref = 8 name bytes
};

struct MdEvent {
    MdKind kind;
    char side;
    uint16_t locate;
    uint32_t shares;
    uint32_t price;
    uint8_t from_snapshot;
    uint8_t pad[3];
    uint64_t ref;
    uint64_t new_ref;
    uint64_t seq;
    uint64_t itch_ts;   // exchange timestamp (ns since midnight)
    uint64_t t0_tsc;    // T0: recvmmsg returned in T1
    uint64_t t1_tsc;    // T1: sequenced + decoded, pushed to md_q
};
static_assert(sizeof(MdEvent) == 64);

// ITCH -> MdEvent. Returns false for messages that don't produce an event.
struct MdDecoder {
    MdEvent* ev = nullptr;
    bool ok = false;
    void on(const itch::AddOrder& m) { *ev = MdEvent{}; ev->kind = MdKind::Add; ev->locate = m.locate; ev->ref = m.ref; ev->side = m.side; ev->shares = m.shares; ev->price = m.price; ev->itch_ts = m.ts; ok = true; }
    void on(const itch::OrderExecuted& m) { *ev = MdEvent{}; ev->kind = MdKind::Exec; ev->locate = m.locate; ev->ref = m.ref; ev->shares = m.shares; ev->new_ref = m.match; ev->itch_ts = m.ts; ok = true; }
    void on(const itch::OrderCancel& m) { *ev = MdEvent{}; ev->kind = MdKind::Cancel; ev->locate = m.locate; ev->ref = m.ref; ev->shares = m.shares; ev->itch_ts = m.ts; ok = true; }
    void on(const itch::OrderDelete& m) { *ev = MdEvent{}; ev->kind = MdKind::Delete; ev->locate = m.locate; ev->ref = m.ref; ev->itch_ts = m.ts; ok = true; }
    void on(const itch::OrderReplace& m) { *ev = MdEvent{}; ev->kind = MdKind::Replace; ev->locate = m.locate; ev->ref = m.orig_ref; ev->new_ref = m.new_ref; ev->shares = m.shares; ev->price = m.price; ev->itch_ts = m.ts; ok = true; }
    void on(const itch::SystemEvent& m) { *ev = MdEvent{}; ev->kind = MdKind::System; ev->side = m.event_code; ev->itch_ts = m.ts; ok = true; }
    void on(const itch::StockDirectory& m) {
        *ev = MdEvent{}; ev->kind = MdKind::Directory; ev->locate = m.locate; std::memcpy(&ev->ref, m.stock.c, 8); ev->itch_ts = m.ts; ok = true;
    }
};

inline bool decode_md(const uint8_t* msg, uint16_t len, MdEvent& ev) {
    MdDecoder d{&ev, false};
    itch::decode(msg, len, d);
    return d.ok;
}

}  // namespace ttt::client
