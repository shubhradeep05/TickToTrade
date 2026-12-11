// Exchange input journal (Step 9.1, DD-51: journal inputs, not outputs).
// Every inbound event that can change engine state is recorded with the exact now_ns the
// engine saw. Records go through an SPSC ring to a writer thread so the event loop never
// blocks on disk. Replaying the journal through the same engine reproduces the ITCH stream
// byte for byte.
#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <thread>

#include "common/spsc_ring.h"

namespace ttt::exch {

enum class JType : uint8_t { StartOfDay = 1, EndOfDay = 2, SessionCreate = 3, Ouch = 4, CancelAll = 5 };

struct JournalRec {
    uint64_t ns;
    uint32_t session;
    uint8_t type;
    uint8_t pad;
    uint16_t len;
    uint8_t data[80];
};
static_assert(sizeof(JournalRec) == 96);

constexpr char kJournalMagic[8] = {'T', 'T', 'T', 'J', 'R', 'N', 'L', '1'};
struct JournalHeader { char magic[8]; char session[10]; char pad[14]; };
static_assert(sizeof(JournalHeader) == 32);

class JournalWriter {
public:
    bool open(const std::string& path, const char session[10]) {
        f_ = std::fopen(path.c_str(), "wb");
        if (!f_) return false;
        JournalHeader h{}; std::memcpy(h.magic, kJournalMagic, 8); std::memcpy(h.session, session, 10);
        std::fwrite(&h, sizeof h, 1, f_);
        running_ = true;
        th_ = std::thread([this] { loop(); });
        return true;
    }
    void write(JType t, uint32_t session, uint64_t ns, const uint8_t* data = nullptr, uint16_t len = 0) {
        if (!f_) return;
        JournalRec r{}; r.ns = ns; r.session = session; r.type = uint8_t(t); r.len = len > 80 ? 80 : len;
        if (data && r.len) std::memcpy(r.data, data, r.len);
        // The journal must be complete for replay; if the writer falls behind we spin briefly
        // rather than drop (counted, so it shows up in stats).
        while (!ring_->try_push(r)) { stalls_.fetch_add(1, std::memory_order_relaxed); std::this_thread::yield(); }
        ++written_;
    }
    void close() {
        if (!f_) return;
        running_ = false;
        if (th_.joinable()) th_.join();
        drain();
        std::fclose(f_); f_ = nullptr;
    }
    uint64_t written() const { return written_; }
    uint64_t stalls() const { return stalls_.load(std::memory_order_relaxed); }
    ~JournalWriter() { close(); }

private:
    void loop() {
        while (running_.load()) { if (!drain()) std::this_thread::sleep_for(std::chrono::milliseconds(1)); }
    }
    bool drain() {
        JournalRec r; bool any = false;
        while (ring_->try_pop(r)) { std::fwrite(&r, sizeof r, 1, f_); any = true; }
        if (any) std::fflush(f_);
        return any;
    }
    std::unique_ptr<SpscRing<JournalRec, (1 << 18)>> ring_ = std::make_unique<SpscRing<JournalRec, (1 << 18)>>();
    std::FILE* f_ = nullptr;
    std::atomic<bool> running_{false};
    std::thread th_;
    uint64_t written_ = 0;
    std::atomic<uint64_t> stalls_{0};
};

}  // namespace ttt::exch
