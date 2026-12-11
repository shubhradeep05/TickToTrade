// Step 6.1: SPSC stress - one thread pushes increasing integers, another pops and checks each is
// previous + 1. Tiny rings (N = 2, 4) stress the full/empty edges. Count via TTT_SPSC_N
// (default 2e7; the plan's 1e9 is a manual run: TTT_SPSC_N=1000000000). TSan uses fewer.
#define TTT_TEST_MAIN
#include "common/test.h"

#include <cstdlib>
#include <memory>
#include <thread>

#include "common/spsc_ring.h"

using namespace ttt;

template <size_t N>
static bool stress(uint64_t count) {
    auto q = std::make_unique<SpscRing<uint64_t, N>>();
    bool ok = true;
    std::thread prod([&] {
        for (uint64_t i = 1; i <= count; ++i) while (!q->try_push(i)) {}
    });
    uint64_t expect = 1, v;
    while (expect <= count) {
        if (q->try_pop(v)) {
            if (v != expect) { ok = false; break; }
            ++expect;
        }
    }
    prod.join();
    return ok && !q->try_pop(v);
}

static uint64_t count_from_env(uint64_t def) {
    if (const char* e = std::getenv("TTT_SPSC_N")) return std::strtoull(e, nullptr, 10);
#ifdef TTT_TSAN
    return def / 100;
#else
    return def;
#endif
}

TEST(spsc_single_thread_edges) {
    SpscRing<int, 4> q;
    int v;
    CHECK(!q.try_pop(v));
    for (int i = 0; i < 4; ++i) CHECK(q.try_push(i));
    CHECK(!q.try_push(99));  // full
    for (int i = 0; i < 4; ++i) { CHECK(q.try_pop(v)); CHECK_EQ(v, i); }
    CHECK(!q.try_pop(v));    // empty
    for (int r = 0; r < 1000; ++r) { CHECK(q.try_push(r)); CHECK(q.try_pop(v)); CHECK_EQ(v, r); }
}

TEST(spsc_stress_large) { CHECK(stress<4096>(count_from_env(20000000))); }
TEST(spsc_stress_n2) { CHECK(stress<2>(count_from_env(2000000))); }
TEST(spsc_stress_n4) { CHECK(stress<4>(count_from_env(2000000))); }

struct Big { uint64_t a[8]; };
TEST(spsc_stress_struct_payload) {
    // 64-byte payload: torn reads would show up as mismatched words.
    auto q = std::make_unique<SpscRing<Big, 256>>();
    uint64_t n = count_from_env(2000000);
    std::thread prod([&] {
        for (uint64_t i = 1; i <= n; ++i) { Big b; for (auto& x : b.a) x = i; while (!q->try_push(b)) {} }
    });
    uint64_t expect = 1; bool ok = true; Big b;
    while (expect <= n) {
        if (!q->try_pop(b)) continue;
        for (auto x : b.a) if (x != expect) ok = false;
        ++expect;
    }
    prod.join();
    CHECK(ok);
}
