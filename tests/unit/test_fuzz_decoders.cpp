// Step 1.5 fuzz harness: random bytes (random lengths 0-2000) through every decoder.
// Must never crash; run under ASan+UBSan. Iterations: TTT_FUZZ_ITERS (default 1e6; CI 1e7).
#define TTT_TEST_MAIN
#include "common/test.h"

#include <cstdlib>
#include <memory>
#include <vector>

#include "common/rng.h"
#include "protocol/itch.h"
#include "protocol/moldudp64.h"
#include "protocol/ouch_lite.h"
#include "protocol/snapshot.h"
#include "protocol/soupbintcp.h"

using namespace ttt;

struct Sink {
    uint64_t n = 0;
    template <class M> void on(const M&) { ++n; }
    void on_unknown(const uint8_t*, size_t) { ++n; }
    void on_packet(char, const uint8_t* p, size_t len) {
        ouch::decode_inbound(p, len, *this);
        ouch::decode_outbound(p, len, *this);
        itch::decode(p, len, *this);
        soup::LoginRequest lr; soup::decode_login(p, len, lr);
        uint64_t s; snap::decode_end(p, len, s);
    }
};

TEST(fuzz_all_decoders) {
    long iters = 1000000;
    if (const char* e = std::getenv("TTT_FUZZ_ITERS")) iters = std::atol(e);
    Rng r(12345);
    Sink sink;
    auto fr = std::make_unique<soup::FrameReader<65536>>();
    for (long i = 0; i < iters; ++i) {
        size_t len = size_t(r.below(2001));
        // Exact-size heap buffer so ASan catches any overread.
        std::unique_ptr<uint8_t[]> buf(new uint8_t[len ? len : 1]);
        // Bias first byte toward valid type letters so decoders get deep.
        for (size_t k = 0; k < len; ++k) buf[k] = uint8_t(r.next());
        if (len && r.chance(0.7)) buf[0] = uint8_t("SRAFECXDUPOJ"[r.below(12)]);
        itch::decode(buf.get(), len, sink);
        ouch::decode_inbound(buf.get(), len, sink);
        ouch::decode_outbound(buf.get(), len, sink);
        mold::PacketView v;
        if (v.parse(buf.get(), len)) {
            v.for_each([&](uint64_t, const uint8_t* p, uint16_t l) { itch::decode(p, l, sink); });
        }
        mold::Request rq; mold::decode(buf.get(), len, rq);
        uint64_t s; snap::decode_end(buf.get(), len, s);
        if (!fr->feed(buf.get(), len, sink)) fr->reset();
    }
    std::printf("  %ld iterations, %llu callbacks\n", iters, (unsigned long long)sink.n);
    CHECK(true);
}
