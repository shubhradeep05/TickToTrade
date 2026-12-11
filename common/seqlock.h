// Single-writer seqlock (DD-40). Readers never write shared memory, so they can't slow the
// writer. Layout is {uint64 seq; T data} so a Python reader can use it from shared memory.
#pragma once
#include <sys/mman.h>
#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <string>
#include <type_traits>

namespace ttt {

template <class T>
struct SeqlockBlock {
    static_assert(std::is_trivially_copyable_v<T>);
    std::atomic<uint64_t> seq{0};
    uint64_t pad_[7];
    T data;

    void write(const T& v) {
        uint64_t s = seq.load(std::memory_order_relaxed);
        seq.store(s + 1, std::memory_order_relaxed);          // odd: write in progress
        std::atomic_thread_fence(std::memory_order_release);
        copy_out(&data, &v);
        std::atomic_thread_fence(std::memory_order_release);
        seq.store(s + 2, std::memory_order_release);          // even: stable
    }
    // Returns false if it could not get a consistent copy within `tries`.
    bool read(T& out, int tries = 1000) const {
        for (int i = 0; i < tries; ++i) {
            uint64_t s1 = seq.load(std::memory_order_acquire);
            if (s1 & 1) continue;
            copy_in(&out, &data);
            std::atomic_thread_fence(std::memory_order_acquire);
            uint64_t s2 = seq.load(std::memory_order_relaxed);
            if (s1 == s2) return true;
        }
        return false;
    }

private:
    // Byte-wise copies through volatile-free memcpy on a racy region are formally a data race in
    // C++; seqlocks accept that and detect torn reads with the sequence check. We copy with
    // relaxed atomic word loads/stores to keep TSan quiet and stay well-defined.
    static void copy_out(T* dst, const T* src) {
        static_assert(sizeof(T) % 8 == 0, "seqlock payload must be a multiple of 8 bytes");
        auto* d = reinterpret_cast<uint64_t*>(dst);
        uint64_t w[sizeof(T) / 8]; std::memcpy(w, src, sizeof(T));
        for (size_t i = 0; i < sizeof(T) / 8; ++i) __atomic_store_n(d + i, w[i], __ATOMIC_RELAXED);
    }
    static void copy_in(T* dst, const T* src) {
        auto* s = reinterpret_cast<const uint64_t*>(src);
        uint64_t w[sizeof(T) / 8];
        for (size_t i = 0; i < sizeof(T) / 8; ++i) w[i] = __atomic_load_n(s + i, __ATOMIC_RELAXED);
        std::memcpy(dst, w, sizeof(T));
    }
};

// Maps a POSIX shared-memory object holding a SeqlockBlock<T>.
template <class T>
SeqlockBlock<T>* shm_seqlock_create(const std::string& name) {
    int fd = shm_open(name.c_str(), O_CREAT | O_RDWR, 0644);
    if (fd < 0) return nullptr;
    if (ftruncate(fd, sizeof(SeqlockBlock<T>)) != 0) { close(fd); return nullptr; }
    void* p = mmap(nullptr, sizeof(SeqlockBlock<T>), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (p == MAP_FAILED) return nullptr;
    std::memset(p, 0, sizeof(SeqlockBlock<T>));
    return static_cast<SeqlockBlock<T>*>(p);
}

}  // namespace ttt
