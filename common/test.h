// A ~100-line homemade test framework (DD-03). Include once per test binary.
//   TEST(name) { CHECK(x); CHECK_EQ(a, b); }
//   int main() { return ttt::test::run_all(); }   (or define TTT_TEST_MAIN before including)
#pragma once
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <string>
#include <vector>

namespace ttt::test {

struct Case { const char* name; void (*fn)(); };
inline std::vector<Case>& registry() { static std::vector<Case> r; return r; }
inline int& failures() { static int f = 0; return f; }
inline int& checks() { static int c = 0; return c; }

struct Registrar { Registrar(const char* n, void (*f)()) { registry().push_back({n, f}); } };

template <class T> std::string show(const T& v) {
    if constexpr (requires(std::ostream& o) { o << v; }) { std::ostringstream o; o << v; return o.str(); }
    else return "<?>";
}
inline std::string show(unsigned char v) { return std::to_string(static_cast<unsigned>(v)); }
inline std::string show(signed char v) { return std::to_string(static_cast<int>(v)); }

inline int run_all(int argc = 0, char** argv = nullptr) {
    const char* filter = (argc > 1) ? argv[1] : nullptr;
    int ran = 0, failed_cases = 0;
    for (auto& c : registry()) {
        if (filter && !std::strstr(c.name, filter)) continue;
        int before = failures();
        c.fn();
        ++ran;
        bool ok = failures() == before;
        if (!ok) ++failed_cases;
        std::printf("[%s] %s\n", ok ? "PASS" : "FAIL", c.name);
    }
    std::printf("%d tests, %d failed, %d checks\n", ran, failed_cases, checks());
    return failed_cases ? 1 : 0;
}

}  // namespace ttt::test

#define TTT_CAT2(a, b) a##b
#define TTT_CAT(a, b) TTT_CAT2(a, b)
#define TEST(name)                                                              \
    static void TTT_CAT(test_fn_, name)();                                      \
    static ::ttt::test::Registrar TTT_CAT(test_reg_, name)(#name, &TTT_CAT(test_fn_, name)); \
    static void TTT_CAT(test_fn_, name)()

#define CHECK(cond)                                                             \
    do {                                                                        \
        ++::ttt::test::checks();                                                \
        if (!(cond)) {                                                          \
            ++::ttt::test::failures();                                          \
            std::printf("  %s:%d CHECK(%s) failed\n", __FILE__, __LINE__, #cond); \
        }                                                                       \
    } while (0)

#define CHECK_EQ(a, b)                                                          \
    do {                                                                        \
        ++::ttt::test::checks();                                                \
        const auto _va = (a); const auto _vb = (b);                                     \
        if (!(_va == _vb)) {                                                    \
            ++::ttt::test::failures();                                          \
            std::printf("  %s:%d CHECK_EQ(%s, %s) failed: %s vs %s\n", __FILE__, __LINE__, #a, #b, \
                        ::ttt::test::show(_va).c_str(), ::ttt::test::show(_vb).c_str()); \
        }                                                                       \
    } while (0)

// Stops the current test on failure (avoids cascades / out-of-bounds after a failed check).
#define REQUIRE(cond)                                                           \
    do {                                                                        \
        ++::ttt::test::checks();                                                \
        if (!(cond)) {                                                          \
            ++::ttt::test::failures();                                          \
            std::printf("  %s:%d REQUIRE(%s) failed\n", __FILE__, __LINE__, #cond); \
            return;                                                             \
        }                                                                       \
    } while (0)

#ifdef TTT_TEST_MAIN
int main(int argc, char** argv) { return ::ttt::test::run_all(argc, argv); }
#endif
