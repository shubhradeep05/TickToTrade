// Async binary logger (Step 0.6, DD-10). Each thread owns an SPSC ring of fixed 64-byte
// records; a logger thread drains all rings, formats text and writes the file.
// If a ring is full the record is dropped and dropped_logs is incremented (never block).
#pragma once
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "clock.h"
#include "spsc_ring.h"

namespace ttt {

enum class LogLevel : uint16_t { Debug, Info, Warn, Error };

struct LogRecord {
    uint64_t tsc;
    uint16_t level;
    uint16_t event;
    uint32_t thread;
    uint64_t a[6];
};
static_assert(sizeof(LogRecord) == 64);

// event_id -> printf format with up to 6 %llu/%lld-style args (each arg is a uint64).
struct LogEvent { uint16_t id; const char* fmt; };

class LogRing {
public:
    bool push(const LogRecord& r) {
        if (ring_.try_push(r)) return true;
        dropped_.store(dropped_.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
        return false;
    }
    bool pop(LogRecord& r) { return ring_.try_pop(r); }
    uint64_t dropped() const { return dropped_.load(std::memory_order_relaxed); }
private:
    SpscRing<LogRecord, 8192> ring_;
    std::atomic<uint64_t> dropped_{0};
};

class Logger {
public:
    // Register the event table before starting.
    void set_events(std::vector<LogEvent> ev) {
        uint16_t mx = 0;
        for (auto& e : ev) mx = e.id > mx ? e.id : mx;
        fmts_.assign(mx + 1, nullptr);
        for (auto& e : ev) fmts_[e.id] = e.fmt;
    }
    // Call at start-up, once per producing thread. Returns the ring (owned by the logger).
    LogRing* make_ring(const char* thread_name) {
        rings_.push_back(std::make_unique<LogRing>());
        names_.push_back(thread_name);
        return rings_.back().get();
    }
    bool open(const std::string& path, const TscClock* clk) {
        f_ = std::fopen(path.c_str(), "w");
        clk_ = clk;
        return f_ != nullptr;
    }
    void write_text(const std::string& s) {  // start-up only (config dump etc.)
        if (f_) { std::fputs(s.c_str(), f_); std::fflush(f_); }
    }
    void start() { running_ = true; th_ = std::thread([this] { loop(); }); }
    void stop() {
        running_ = false;
        if (th_.joinable()) th_.join();
        drain();
        if (f_) { std::fclose(f_); f_ = nullptr; }
    }
    uint64_t dropped() const {
        uint64_t d = 0; for (auto& r : rings_) d += r->dropped(); return d;
    }
    ~Logger() { if (running_) stop(); }

private:
    void loop() {
        while (running_) {
            if (!drain()) std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    }
    bool drain() {
        bool any = false;
        LogRecord r;
        char line[512];
        for (size_t i = 0; i < rings_.size(); ++i) {
            while (rings_[i]->pop(r)) {
                any = true;
                if (!f_) continue;
                const char* fmt = (r.event < fmts_.size() && fmts_[r.event]) ? fmts_[r.event] : "event %llu %llu %llu %llu %llu %llu";
                char msg[384];
                std::snprintf(msg, sizeof msg, fmt, (unsigned long long)r.a[0], (unsigned long long)r.a[1],
                              (unsigned long long)r.a[2], (unsigned long long)r.a[3], (unsigned long long)r.a[4],
                              (unsigned long long)r.a[5]);
                uint64_t ns = clk_ ? clk_->tsc_to_mono_ns(r.tsc) : r.tsc;
                static const char* lv[] = {"DBG", "INF", "WRN", "ERR"};
                std::snprintf(line, sizeof line, "%llu.%06llu %s [%s] %s\n", (unsigned long long)(ns / 1000000000ULL),
                              (unsigned long long)((ns / 1000ULL) % 1000000ULL), lv[r.level & 3], names_[i].c_str(), msg);
                std::fputs(line, f_);
            }
        }
        if (any && f_) std::fflush(f_);
        return any;
    }

    std::vector<std::unique_ptr<LogRing>> rings_;
    std::vector<std::string> names_;
    std::vector<const char*> fmts_;
    std::FILE* f_ = nullptr;
    const TscClock* clk_ = nullptr;
    std::atomic<bool> running_{false};
    std::thread th_;
};

// Hot-path front-end: fixed binary record, no formatting.
inline void log_event(LogRing* ring, LogLevel lv, uint16_t ev, uint64_t a0 = 0, uint64_t a1 = 0, uint64_t a2 = 0,
                      uint64_t a3 = 0, uint64_t a4 = 0, uint64_t a5 = 0) {
    if (!ring) return;
    LogRecord r{rdtsc(), static_cast<uint16_t>(lv), ev, 0, {a0, a1, a2, a3, a4, a5}};
    ring->push(r);
}

}  // namespace ttt
