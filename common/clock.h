// Clocks. DD-06: TSC for measuring (tsc_*), CLOCK_REALTIME for protocol timestamps (ns_*).
// DD-07: FakeClock exists from day 1; anything that reads time takes the clock as input.
#pragma once
#include <x86intrin.h>
#include <time.h>

#include <cstdint>
#include <cstdio>
#include <fstream>
#include <string>

namespace ttt {

inline uint64_t mono_raw_ns() {
    timespec ts; clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + static_cast<uint64_t>(ts.tv_nsec);
}
inline uint64_t mono_ns() {
    timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + static_cast<uint64_t>(ts.tv_nsec);
}
inline uint64_t realtime_ns() {
    timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

inline uint64_t rdtsc() { return __rdtsc(); }

// Converts TSC ticks to ns with integer multiply-shift: ns = ticks * mult >> shift.
__extension__ typedef unsigned __int128 u128;

class TscClock {
public:
    static constexpr int kShift = 24;
    // Calibrate against CLOCK_MONOTONIC_RAW over `calib_ms`.
    void calibrate(uint64_t calib_ms = 200) {
        uint64_t t0 = mono_raw_ns(), c0 = rdtsc();
        uint64_t target = t0 + calib_ms * 1000000ULL, t1;
        do { t1 = mono_raw_ns(); } while (t1 < target);
        uint64_t c1 = rdtsc();
        double ticks_per_ns = static_cast<double>(c1 - c0) / static_cast<double>(t1 - t0);
        mult_ = static_cast<uint64_t>((1.0 / ticks_per_ns) * static_cast<double>(1ULL << kShift));
        tsc0_ = c1; ns0_ = t1;
        ghz_ = ticks_per_ns;
    }
    uint64_t now_tsc() const { return rdtsc(); }
    // Duration conversion (ticks -> ns). Uses 128-bit to avoid overflow on long spans.
    uint64_t ticks_to_ns(uint64_t ticks) const {
        return static_cast<uint64_t>((static_cast<u128>(ticks) * mult_) >> kShift);
    }
    uint64_t ns_to_ticks(uint64_t ns) const {
        return static_cast<uint64_t>((static_cast<u128>(ns) << kShift) / (mult_ ? mult_ : 1));
    }
    // Monotonic-raw estimate of a TSC reading.
    uint64_t tsc_to_mono_ns(uint64_t tsc) const {
        return tsc >= tsc0_ ? ns0_ + ticks_to_ns(tsc - tsc0_) : ns0_ - ticks_to_ns(tsc0_ - tsc);
    }
    double ghz() const { return ghz_; }
    uint64_t mult() const { return mult_; }

    // Warns (returns false) if constant_tsc / nonstop_tsc are missing.
    static bool check_cpu_flags(bool print = true) {
        std::ifstream f("/proc/cpuinfo");
        std::string line; bool c = false, n = false;
        while (std::getline(f, line)) {
            if (line.rfind("flags", 0) == 0) {
                c = line.find(" constant_tsc") != std::string::npos;
                n = line.find(" nonstop_tsc") != std::string::npos;
                break;
            }
        }
        if (print && !(c && n))
            std::fprintf(stderr, "WARNING: CPU lacks constant_tsc/nonstop_tsc; TSC timings unreliable\n");
        return c && n;
    }

private:
    uint64_t mult_ = 1ULL << kShift;
    uint64_t tsc0_ = 0, ns0_ = 0;
    double ghz_ = 1.0;
};

// Protocol clock: wall-clock ns since UTC midnight.
struct WallClock {
    static uint64_t ns_since_midnight() { return realtime_ns() % (86400ULL * 1000000000ULL); }
    uint64_t now_ns() const { return ns_since_midnight(); }
};

// A clock set by hand (replays and tests).
struct FakeClock {
    uint64_t t = 0;
    uint64_t now_ns() const { return t; }
    void set(uint64_t v) { t = v; }
    void advance(uint64_t d) { t += d; }
};

// Today's date as YYYYMMDD (UTC).
inline std::string today_yyyymmdd() {
    time_t now = time(nullptr); tm g{}; gmtime_r(&now, &g);
    char b[48]; std::snprintf(b, sizeof b, "%04d%02d%02d", g.tm_year + 1900, g.tm_mon + 1, g.tm_mday);
    return b;
}

}  // namespace ttt
