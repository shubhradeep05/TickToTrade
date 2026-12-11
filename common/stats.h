// Self-describing stats snapshot in POSIX shared memory, written through a seqlock (Step 6.6).
// The writer registers named uint64 slots at start-up and writes their names (one per line, in
// slot order) to /dev/shm/<name>.schema so the Python dashboard needs no hand-mirrored layout.
// Signed values are stored as two's complement; strings are packed 8 chars per slot.
#pragma once
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "common/seqlock.h"

namespace ttt {

constexpr size_t kMaxStats = 2048;
struct StatsBlob { uint64_t v[kMaxStats]; };

class StatsWriter {
public:
    // Register before open().
    int add(const std::string& name) { names_.push_back(name); return int(names_.size() - 1); }
    bool open(const std::string& shm_name) {
        name_ = shm_name;
        blk_ = shm_seqlock_create<StatsBlob>("/" + shm_name);
        if (!blk_) return false;
        std::string schema = "/dev/shm/" + shm_name + ".schema";
        if (std::FILE* f = std::fopen(schema.c_str(), "w")) {
            for (auto& n : names_) std::fprintf(f, "%s\n", n.c_str());
            std::fclose(f);
        }
        std::memset(&scratch_, 0, sizeof scratch_);
        return true;
    }
    void set(int idx, uint64_t v) { if (idx >= 0 && size_t(idx) < kMaxStats) scratch_.v[idx] = v; }
    void set_i(int idx, int64_t v) { set(idx, static_cast<uint64_t>(v)); }
    void set_str(int idx, const char* s, size_t n) {  // n <= 8
        uint64_t w = 0; std::memcpy(&w, s, n < 8 ? n : 8); set(idx, w);
    }
    void publish() { if (blk_) blk_->write(scratch_); }
    size_t size() const { return names_.size(); }

private:
    std::string name_;
    std::vector<std::string> names_;
    SeqlockBlock<StatsBlob>* blk_ = nullptr;
    StatsBlob scratch_;
};

}  // namespace ttt
