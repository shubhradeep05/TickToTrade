// Step 6.2: an honest queue benchmark. The producer writes tsc_now into each item; the consumer
// records tsc_now - item.tsc in a histogram. Compares:
//   (a) SpscRing  (b) std::mutex + std::condition_variable + std::deque  (c) std::mutex + busy-poll
// Threads pinned to two different physical cores (args). Reports throughput and handoff
// latency percentiles. Two modes: "throughput" (producer runs flat out) and "latency" (producer
// paces one item per ~2 us so we measure handoff, not queueing).
//   bench_spsc [items=2000000] [core_a=2] [core_b=4]
#include <pthread.h>
#include <immintrin.h>

#include <atomic>
#include <chrono>
#include <cinttypes>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>

#include "common/clock.h"
#include "common/histogram.h"
#include "common/spsc_ring.h"

using namespace ttt;

struct Item { uint64_t tsc; uint64_t seq; };

static void pin(int core) {
    cpu_set_t s; CPU_ZERO(&s); CPU_SET(core, &s);
    pthread_setaffinity_np(pthread_self(), sizeof s, &s);
}

struct SpscQ {
    SpscRing<Item, 4096> r;
    bool push(const Item& i) { return r.try_push(i); }
    bool pop(Item& i) { return r.try_pop(i); }
    void close() {}
};
struct CondvarQ {
    std::mutex m; std::condition_variable cv; std::deque<Item> q; bool closed = false;
    bool push(const Item& i) { { std::lock_guard<std::mutex> g(m); q.push_back(i); } cv.notify_one(); return true; }
    bool pop(Item& i) {
        std::unique_lock<std::mutex> g(m);
        cv.wait(g, [&] { return !q.empty() || closed; });
        if (q.empty()) return false;
        i = q.front(); q.pop_front(); return true;
    }
    void close() { { std::lock_guard<std::mutex> g(m); closed = true; } cv.notify_all(); }
};
struct MutexSpinQ {
    std::mutex m; std::deque<Item> q;
    bool push(const Item& i) { std::lock_guard<std::mutex> g(m); q.push_back(i); return true; }
    bool pop(Item& i) { std::lock_guard<std::mutex> g(m); if (q.empty()) return false; i = q.front(); q.pop_front(); return true; }
    void close() {}
};

template <class Q>
static void run(const char* name, uint64_t n, int ca, int cb, const TscClock& clk, bool paced) {
    auto q = std::make_unique<Q>();
    auto h = std::make_unique<Histogram>();
    std::atomic<bool> go{false};
    uint64_t gap_ticks = clk.ns_to_ticks(2000);
    std::thread cons([&] {
        pin(cb);
        Item it; uint64_t got = 0;
        go = true;
        while (got < n) {
            if (q->pop(it)) { h->record(clk.ticks_to_ns(rdtsc() - it.tsc)); ++got; }
            else _mm_pause();
        }
    });
    pin(ca);
    while (!go) {}
    uint64_t t0 = mono_ns();
    for (uint64_t i = 0; i < n; ++i) {
        if (paced) { uint64_t until = rdtsc() + gap_ticks; while (rdtsc() < until) _mm_pause(); }
        Item it{rdtsc(), i};
        while (!q->push(it)) _mm_pause();
    }
    cons.join();
    double secs = double(mono_ns() - t0) / 1e9;
    std::printf("| %-26s | %-10s | %12.0f | %8" PRIu64 " | %8" PRIu64 " | %9" PRIu64 " | %9" PRIu64 " |\n", name,
                paced ? "latency" : "throughput", double(n) / secs, h->percentile(50), h->percentile(99), h->percentile(99.9), h->max());
}

int main(int argc, char** argv) {
    uint64_t n = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 2000000;
    int ca = argc > 2 ? std::atoi(argv[2]) : 2, cb = argc > 3 ? std::atoi(argv[3]) : 4;
    TscClock clk; clk.calibrate(200);
    std::printf("items %" PRIu64 ", producer core %d, consumer core %d, TSC %.3f GHz\n\n", n, ca, cb, clk.ghz());
    std::printf("| queue                      | mode       |     items/s  | p50 ns   | p99 ns   | p99.9 ns  | max ns    |\n");
    std::printf("|----------------------------|------------|--------------|----------|----------|-----------|-----------|\n");
    for (bool paced : {false, true}) {
        uint64_t m = paced ? n / 10 : n;
        run<SpscQ>("(a) SpscRing", m, ca, cb, clk, paced);
        run<CondvarQ>("(b) mutex+condvar+deque", m, ca, cb, clk, paced);
        run<MutexSpinQ>("(c) mutex+busy-poll", m, ca, cb, clk, paced);
    }
    return 0;
}
