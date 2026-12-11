// Stage 0 unit tests: endian, clocks, histogram, config, pool, flat hash map, token bucket, logger.
#define TTT_TEST_MAIN
#include "common/test.h"

#include <algorithm>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/clock.h"
#include "common/config.h"
#include "common/endian.h"
#include "common/flat_hash_map.h"
#include "common/histogram.h"
#include "common/log.h"
#include "common/pool.h"
#include "common/rng.h"
#include "common/seqlock.h"
#include "common/token_bucket.h"

using namespace ttt;

TEST(endian_edges) {
    uint8_t b[8];
    store_be16(b, 0x1234); CHECK_EQ(b[0], 0x12); CHECK_EQ(b[1], 0x34); CHECK_EQ(load_be16(b), 0x1234);
    store_be32(b, 0xDEADBEEF); CHECK_EQ(b[0], 0xDE); CHECK_EQ(load_be32(b), 0xDEADBEEFu);
    store_be64(b, 0x0102030405060708ULL); CHECK_EQ(b[0], 1); CHECK_EQ(b[7], 8);
    store_be48(b, 0x0000FFFFFFFFFFFFULL); CHECK_EQ(load_be48(b), 0x0000FFFFFFFFFFFFULL);
    store_be48(b, 0); CHECK_EQ(load_be48(b), 0ULL);
    store_be48(b, 1); CHECK_EQ(b[5], 1); CHECK_EQ(b[0], 0);
    // High bit of each byte set (sign-extension trap).
    uint8_t h[6] = {0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};
    CHECK_EQ(load_be48(h), 0xFFFFFFFFFFFFULL);
    uint8_t h4[4] = {0x80, 0, 0, 0}; CHECK_EQ(load_be32(h4), 0x80000000u);
}

TEST(endian_random_roundtrip) {
    Rng r(7); uint8_t b[8];
    for (int i = 0; i < 1000000; ++i) {
        uint64_t v = r.next();
        store_be16(b, uint16_t(v)); if (load_be16(b) != uint16_t(v)) { CHECK(false); break; }
        store_be32(b, uint32_t(v)); if (load_be32(b) != uint32_t(v)) { CHECK(false); break; }
        store_be48(b, v & 0xFFFFFFFFFFFFULL); if (load_be48(b) != (v & 0xFFFFFFFFFFFFULL)) { CHECK(false); break; }
        store_be64(b, v); if (load_be64(b) != v) { CHECK(false); break; }
    }
    CHECK(true);
}

TEST(alpha_pad_trim) {
    uint8_t b[8];
    store_alpha(b, 8, "ABC");
    CHECK(std::memcmp(b, "ABC     ", 8) == 0);
    CHECK(load_alpha(b, 8) == "ABC");
    store_alpha(b, 8, "TOOLONGNAME");
    CHECK(load_alpha(b, 8) == "TOOLONGN");
    store_alpha(b, 8, "");
    CHECK(load_alpha(b, 8).empty());
}

TEST(tsc_calibration_within_1pct) {
    TscClock c; c.calibrate(200);
    uint64_t t0 = mono_raw_ns(), c0 = rdtsc();
    std::this_thread::sleep_for(std::chrono::seconds(1));
    uint64_t t1 = mono_raw_ns(), c1 = rdtsc();
    double real = double(t1 - t0), est = double(c.ticks_to_ns(c1 - c0));
    double err = std::abs(est - real) / real;
    std::printf("  tsc %.3f GHz, err %.4f%%\n", c.ghz(), err * 100);
    CHECK(err < 0.01);
    CHECK(c.ns_to_ticks(c.ticks_to_ns(1000000)) - 1000000 < 1000 || 1000000 - c.ns_to_ticks(c.ticks_to_ns(1000000)) < 1000);
}

TEST(fake_clock) {
    FakeClock f; CHECK_EQ(f.now_ns(), 0ULL);
    f.set(100); f.advance(50); CHECK_EQ(f.now_ns(), 150ULL);
    WallClock w; CHECK(w.now_ns() < 86400ULL * 1000000000ULL);
}

TEST(histogram_buckets_monotonic) {
    for (int b = 1; b < Histogram::kBuckets; ++b)
        CHECK(Histogram::bucket_low(b) == Histogram::bucket_low(b - 1) + Histogram::bucket_width(b - 1));
    for (uint64_t v : {0ULL, 1ULL, 15ULL, 16ULL, 17ULL, 31ULL, 32ULL, 1000ULL, 123456789ULL, 10000000000ULL}) {
        int b = Histogram::bucket_of(v);
        CHECK(v >= Histogram::bucket_low(b) && v < Histogram::bucket_low(b) + Histogram::bucket_width(b));
    }
}

TEST(histogram_percentiles_within_6pct) {
    auto h = std::make_unique<Histogram>();
    Rng r(3);
    std::vector<uint64_t> v;
    for (int i = 0; i < 1000000; ++i) {
        // log-uniform-ish latency distribution 50 ns .. 5 ms
        uint64_t x = uint64_t(50.0 * std::exp(r.uniform() * 11.5));
        v.push_back(x); h->record(x);
    }
    std::sort(v.begin(), v.end());
    for (double p : {1.0, 10.0, 50.0, 90.0, 99.0, 99.9, 99.99}) {
        uint64_t exact = v[size_t(p / 100.0 * double(v.size()))];
        uint64_t est = h->percentile(p);
        double err = std::abs(double(est) - double(exact)) / double(exact);
        if (err > 0.06) std::printf("  p%.2f exact %llu est %llu err %.3f\n", p, (unsigned long long)exact, (unsigned long long)est, err);
        CHECK(err <= 0.06);
    }
    CHECK_EQ(h->count(), 1000000ULL);
    CHECK_EQ(h->max(), v.back());
    auto h2 = std::make_unique<Histogram>(); h2->record(5); h2->merge(*h);
    CHECK_EQ(h2->count(), 1000001ULL);
    h2->reset(); CHECK_EQ(h2->count(), 0ULL); CHECK_EQ(h2->percentile(50), 0ULL);
}

TEST(config_parse) {
    Config c;
    c.parse_line("  port = 30100  # order port");
    c.parse_line("# comment only");
    c.parse_line("name=hello world");
    c.parse_line("list = a, b ,c");
    c.parse_line("flag = yes");
    CHECK_EQ(c.get_int("port"), 30100);
    CHECK_EQ(c.get_str("name"), std::string("hello world"));
    CHECK_EQ(c.get_int("missing", 7), 7);
    CHECK_EQ(c.get_list("list").size(), 3u);
    CHECK_EQ(c.get_list("list")[1], std::string("b"));
    CHECK(c.get_bool("flag"));
    CHECK(c.dump_used().find("port = 30100") != std::string::npos);
}

TEST(pool_full_empty) {
    Pool<int> p(4);
    uint32_t a = p.alloc(), b = p.alloc(), c = p.alloc(), d = p.alloc();
    CHECK(a != kNone && b != kNone && c != kNone && d != kNone);
    CHECK(p.full());
    CHECK_EQ(p.alloc(), kNone);
    CHECK(p.valid(b));
    p.free(b);
    CHECK(!p.valid(b));
    CHECK_EQ(p.used(), 3u);
    uint32_t e = p.alloc(); CHECK_EQ(e, b);
    Pool<int> z(0); CHECK_EQ(z.alloc(), kNone);
}

TEST(flat_hash_map_vs_unordered) {
    FlatHashMap m(1 << 12);
    std::unordered_map<uint64_t, uint32_t> ref;
    Rng r(11);
    for (int i = 0; i < 500000; ++i) {
        uint64_t k = r.below(4000);  // dense keys -> long probe chains, many erases
        int op = int(r.below(3));
        if (op == 0) {
            uint32_t v = uint32_t(r.next());
            bool ok = m.insert(k, v);
            if (ok) ref[k] = v; else CHECK(ref.size() >= m.max_size());
        } else if (op == 1) {
            CHECK_EQ(m.erase(k), ref.erase(k) == 1);
        } else {
            auto it = ref.find(k);
            uint32_t f = m.find(k);
            if (it == ref.end()) { if (f != FlatHashMap::kNotFound) { CHECK(false); break; } }
            else if (f != it->second) { CHECK(false); break; }
        }
    }
    CHECK_EQ(m.size(), ref.size());
    for (auto& [k, v] : ref) CHECK_EQ(m.find(k), v);
}

TEST(flat_hash_map_full) {
    FlatHashMap m(16);  // 16 slots, 12 max
    for (uint64_t i = 0; i < 12; ++i) CHECK(m.insert(i * 1000, uint32_t(i)));
    CHECK(!m.insert(99999, 1));
    CHECK(m.insert(0, 42));  // overwrite still allowed when full
    CHECK_EQ(m.find(0), 42u);
    CHECK(m.erase(0)); CHECK(m.insert(99999, 1));
    FlatHashMap e(16); CHECK_EQ(e.find(5), FlatHashMap::kNotFound); CHECK(!e.erase(5));
}

TEST(token_bucket) {
    TokenBucket tb(10, 5, 0);  // 10/s, burst 5
    for (int i = 0; i < 5; ++i) CHECK(tb.try_take(0));
    CHECK(!tb.try_take(0));
    CHECK(!tb.try_take(50'000'000));   // 50 ms -> 0.5 token
    CHECK(tb.try_take(100'000'000));   // 100 ms -> 1 token total
    CHECK(!tb.try_take(100'000'000));
    CHECK(tb.try_take(1000'000'000'000ULL));  // long gap: refills to cap without overflow
    CHECK_EQ(tb.tokens(), 4ULL);
}

TEST(logger_roundtrip) {
    TscClock clk; clk.calibrate(20);
    Logger lg;
    lg.set_events({{1, "hello %llu %llu"}, {2, "gap seq=%llu count=%llu"}});
    LogRing* ring = lg.make_ring("t1");
    std::string path = "/tmp/ttt_test_log.txt";
    CHECK(lg.open(path, &clk));
    lg.start();
    log_event(ring, LogLevel::Info, 1, 7, 8);
    log_event(ring, LogLevel::Warn, 2, 100, 3);
    lg.stop();
    std::FILE* f = std::fopen(path.c_str(), "r");
    REQUIRE(f);
    char buf[4096]; size_t n = std::fread(buf, 1, sizeof buf - 1, f); buf[n] = 0; std::fclose(f);
    CHECK(std::strstr(buf, "hello 7 8") != nullptr);
    CHECK(std::strstr(buf, "gap seq=100 count=3") != nullptr);
    // Full ring drops, never blocks.
    LogRing r2; LogRecord rec{};
    int pushed = 0; for (int i = 0; i < 10000; ++i) pushed += r2.push(rec);
    CHECK_EQ(pushed, 8192); CHECK_EQ(r2.dropped(), 10000ULL - 8192ULL);
}

struct Snap { uint64_t a, b, c, d; };
TEST(seqlock_consistent) {
    auto blk = std::make_unique<SeqlockBlock<Snap>>();
    std::atomic<bool> stop{false};
    std::thread w([&] { for (uint64_t i = 1; i < 2000000 && !stop; ++i) blk->write({i, i, i, i}); stop = true; });
    uint64_t torn = 0, reads = 0;
    while (!stop) {
        Snap s; if (blk->read(s)) { ++reads; if (!(s.a == s.b && s.b == s.c && s.c == s.d)) ++torn; }
    }
    w.join();
    CHECK_EQ(torn, 0ULL);
    std::printf("  %llu consistent reads\n", (unsigned long long)reads);
}

TEST(pool_double_free_ignored) {
    Pool<int> p(4);
    uint32_t a = p.alloc(), b = p.alloc();
    CHECK(p.free(a));
    CHECK(!p.free(a));          // double free: ignored, counted
    CHECK(!p.free(99));         // out of range
    CHECK_EQ(p.bad_frees(), 2ULL);
    uint32_t c = p.alloc(), d = p.alloc(), e = p.alloc();
    CHECK(c != d && d != e && c != e && c != b && d != b && e != b);
    CHECK_EQ(p.alloc(), kNone);
}
