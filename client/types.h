// Messages that flow between the client's threads (all trivially copyable, fixed size).
//   md_q    T1 -> T2 : MdEvent         (md_event.h)
//   order_q T2 -> T3 : OrderRequest
//   exec_q  T3 -> T2 : ExecEvent
#pragma once
#include <cstdint>
#include <string>

#include "protocol/ouch_lite.h"

namespace ttt::client {

enum class ReqType : uint8_t { New = 1, Cancel = 2, Replace = 3 };

struct OrderRequest {
    ReqType type;
    char side;
    uint16_t locate;
    uint32_t shares;
    uint32_t price;
    uint32_t tif;
    uint64_t token_id;      // our token = prefix + base36(token_id)
    uint64_t new_token_id;  // Replace only
    uint64_t trigger_seq;   // feed seq of the update that caused it (0 = timer/control)
    uint64_t t0_tsc;        // T0 of the triggering packet (0 if not md-driven)
    uint64_t t5_tsc;        // risk passed, pushed to order_q
    char stock[8];          // symbol (T2 knows it from the ITCH stock directory)
};
static_assert(sizeof(OrderRequest) == 64);

enum class ExecKind : uint8_t { Accepted = 1, Replaced, Executed, Canceled, Rejected, System, GwUp, GwDown };

struct ExecEvent {
    ExecKind kind;
    char side;
    char liquidity;   // Executed: 'A' added / 'R' removed
    char reason;      // Canceled / Rejected reason, System code
    uint16_t locate;
    uint16_t pad;
    uint32_t shares;
    uint32_t price;
    uint64_t token_id;       // 0 = not one of ours (foreign prefix)
    uint64_t prev_token_id;  // Replaced
    uint64_t ref;            // exchange order ref (Accepted/Replaced)
    uint64_t match;
    uint64_t ts;             // exchange timestamp (ns since midnight)
    uint64_t aux;            // GwUp: login next seq
};
static_assert(sizeof(ExecEvent) == 64);

// Token <-> id. Format (14 chars): 2-char prefix + 12-char base-36 counter (e.g. CA000000000A3F).
inline ouch::Token make_token(const char prefix[2], uint64_t id) {
    static const char* b36 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    ouch::Token t;
    t.c[0] = prefix[0]; t.c[1] = prefix[1];
    for (int i = 13; i >= 2; --i) { t.c[i] = b36[id % 36]; id /= 36; }
    return t;
}
// Returns 0 if the token does not carry our prefix or is malformed.
inline uint64_t parse_token(const char prefix[2], const ouch::Token& t) {
    if (t.c[0] != prefix[0] || t.c[1] != prefix[1]) return 0;
    uint64_t v = 0;
    for (int i = 2; i < 14; ++i) {
        char ch = t.c[i]; int d;
        if (ch >= '0' && ch <= '9') d = ch - '0'; else if (ch >= 'A' && ch <= 'Z') d = ch - 'A' + 10; else return 0;
        v = v * 36 + uint64_t(d);
    }
    return v;
}

}  // namespace ttt::client
