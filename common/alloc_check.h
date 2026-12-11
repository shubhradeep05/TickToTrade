// Zero-allocation proof (Step 8.5). In a TTT_ALLOC_CHECK build, global operator new/delete are
// replaced with versions that count calls made while the calling thread's g_hot_phase flag is
// set. Hot threads set the flag once LIVE and trading; the count must stay 0.
// Include this header in exactly ONE translation unit per binary (it defines operator new).
#pragma once
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <new>

namespace ttt {
inline thread_local bool g_hot_phase = false;
inline std::atomic<uint64_t> g_hot_allocs{0};
inline std::atomic<uint64_t> g_hot_frees{0};
inline uint64_t hot_allocs() { return g_hot_allocs.load(std::memory_order_relaxed); }
inline bool alloc_check_enabled() {
#ifdef TTT_ALLOC_CHECK
    return true;
#else
    return false;
#endif
}
}  // namespace ttt

#ifdef TTT_ALLOC_CHECK
void* operator new(std::size_t n) {
    if (ttt::g_hot_phase) ttt::g_hot_allocs.fetch_add(1, std::memory_order_relaxed);
    if (void* p = std::malloc(n ? n : 1)) return p;
    throw std::bad_alloc();
}
void* operator new[](std::size_t n) {
    if (ttt::g_hot_phase) ttt::g_hot_allocs.fetch_add(1, std::memory_order_relaxed);
    if (void* p = std::malloc(n ? n : 1)) return p;
    throw std::bad_alloc();
}
void operator delete(void* p) noexcept { if (p && ttt::g_hot_phase) ttt::g_hot_frees.fetch_add(1, std::memory_order_relaxed); std::free(p); }
void operator delete[](void* p) noexcept { if (p && ttt::g_hot_phase) ttt::g_hot_frees.fetch_add(1, std::memory_order_relaxed); std::free(p); }
void operator delete(void* p, std::size_t) noexcept { operator delete(p); }
void operator delete[](void* p, std::size_t) noexcept { operator delete[](p); }
#endif
