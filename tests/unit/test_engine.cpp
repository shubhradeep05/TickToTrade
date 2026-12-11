// Stage 2 tests: matching rules + the property test "rebuild books from the ITCH stream and
// compare with the engine after every order" + quantity conservation.
#define TTT_TEST_MAIN
#include "common/test.h"

#include <algorithm>
#include <memory>
#include <vector>

#include "client/book_builder.h"
#include "common/rng.h"
#include "exchange/matching_engine.h"

using namespace ttt;

// Applies ITCH messages (after a real encode/decode round trip) to a client BookBuilder.
struct ItchApplier {
    client::BookBuilder* bb;
    int bad = 0;
    void on(const itch::AddOrder& m) { bad += bb->add(m.locate, m.ref, m.side, m.price, m.shares) != client::Apply::Ok; }
    void on(const itch::OrderExecuted& m) { bad += bb->reduce(m.ref, m.shares) != client::Apply::Ok; }
    void on(const itch::OrderCancel& m) { bad += bb->reduce(m.ref, m.shares) != client::Apply::Ok; }
    void on(const itch::OrderDelete& m) { bad += bb->del(m.ref) != client::Apply::Ok; }
    void on(const itch::OrderReplace& m) { bad += bb->replace(m.orig_ref, m.new_ref, m.shares, m.price) != client::Apply::Ok; }
};

struct Priv { uint32_t session; char type; ouch::Token token; uint32_t shares; uint32_t price; char extra; uint64_t ref; };

struct TestSink {
    client::BookBuilder bb{16, 1 << 20};
    ItchApplier app{&bb};
    std::vector<char> pub_types;
    std::vector<Priv> privs;
    bool record = true;
    template <class M> void pub(const M& m) {
        uint8_t b[64]; size_t n = itch::encode(m, b);
        itch::decode(b, n, app);
        if (record) pub_types.push_back(char(b[0]));
    }
    void priv_rec(uint32_t s, char t, const ouch::Token& tok, uint32_t sh, uint32_t px, char ex, uint64_t ref = 0) {
        if (record) privs.push_back({s, t, tok, sh, px, ex, ref});
    }
    void priv(uint32_t s, const ouch::Accepted& m) { priv_rec(s, 'A', m.token, m.shares, m.price, m.state, m.ref); }
    void priv(uint32_t s, const ouch::Replaced& m) { priv_rec(s, 'U', m.token, m.shares, m.price, m.state, m.ref); }
    void priv(uint32_t s, const ouch::Executed& m) { priv_rec(s, 'E', m.token, m.shares, m.price, m.liquidity); }
    void priv(uint32_t s, const ouch::Canceled& m) { priv_rec(s, 'C', m.token, m.decrement, 0, m.reason); }
    void priv(uint32_t s, const ouch::Rejected& m) { priv_rec(s, 'J', m.token, 0, 0, m.reason); }
    void clear() { pub_types.clear(); privs.clear(); }
};

using Engine = exch::MatchingEngine<TestSink>;

static std::vector<exch::SymbolInfo> syms() {
    return {{itch::Stock::from("ALPHA"), 1500000, 100}, {itch::Stock::from("BRAVO"), 421000, 100}};
}
static ouch::EnterOrder enter(const char* tok, char side, uint32_t sh, uint32_t px, uint32_t tif = ouch::kTifDay, const char* sym = "ALPHA") {
    ouch::EnterOrder e; e.token = ouch::Token::from(tok); e.side = side; e.shares = sh; e.price = px; e.tif = tif;
    e.stock = itch::Stock::from(sym); return e;
}
static std::string types(const TestSink& s) { return std::string(s.pub_types.begin(), s.pub_types.end()); }

TEST(start_of_day_messages) {
    auto sink = std::make_unique<TestSink>();
    Engine e(syms(), {}, *sink);
    e.start_of_day(1);
    CHECK_EQ(types(*sink), std::string("SRRSS"));
    CHECK(e.phase() == exch::Phase::Open);
    e.end_of_day(2);
    CHECK_EQ(types(*sink), std::string("SRRSSSSS"));
}

TEST(price_time_priority_and_partial) {
    auto sink = std::make_unique<TestSink>();
    Engine e(syms(), {}, *sink);
    uint32_t a = e.add_session("A"), b = e.add_session("B"), c = e.add_session("C");
    e.start_of_day(1); sink->clear();
    e.on_enter(a, enter("a1", 'S', 100, 1500000), 2);  // first at 150.00
    e.on_enter(b, enter("b1", 'S', 100, 1500000), 3);  // second at 150.00
    e.on_enter(b, enter("b2", 'S', 100, 1499900), 4);  // better price 149.99
    CHECK_EQ(types(*sink), std::string("AAA"));
    sink->clear();
    e.on_enter(c, enter("c1", 'B', 250, 1500000), 5);
    // fills: b2 @149.99 (better price first), then a1 @150.00 (time), then 50 of b1
    CHECK_EQ(types(*sink), std::string("EEE"));
    std::vector<Priv> ex;
    for (auto& p : sink->privs) if (p.type == 'E' && p.extra == 'A') ex.push_back(p);
    REQUIRE(ex.size() == 3);
    CHECK(ex[0].token == ouch::Token::from("b2")); CHECK_EQ(ex[0].price, 1499900u);
    CHECK(ex[1].token == ouch::Token::from("a1")); CHECK_EQ(ex[1].price, 1500000u);
    CHECK(ex[2].token == ouch::Token::from("b1")); CHECK_EQ(ex[2].shares, 50u);
    CHECK_EQ(e.best_ask(1), 1500000u);
    CHECK_EQ(e.session(c).position[1], 250);
    CHECK_EQ(e.session(b).position[1], -150);
    CHECK_EQ(e.last_trade(1), 1500000u);
}

TEST(ioc_remainder_no_itch) {
    auto sink = std::make_unique<TestSink>();
    Engine e(syms(), {}, *sink);
    uint32_t a = e.add_session("A"), b = e.add_session("B");
    e.start_of_day(1);
    e.on_enter(a, enter("a1", 'S', 100, 1500000), 2);
    sink->clear();
    e.on_enter(b, enter("b1", 'B', 300, 1500000, ouch::kTifIoc), 3);
    CHECK_EQ(types(*sink), std::string("E"));  // no A for the IOC remainder
    REQUIRE(!sink->privs.empty());
    CHECK_EQ(sink->privs.back().type, 'C'); CHECK_EQ(sink->privs.back().extra, 'I'); CHECK_EQ(sink->privs.back().shares, 200u);
    CHECK_EQ(e.best_bid(1), 0u);
}

TEST(cancel_partial_and_full) {
    auto sink = std::make_unique<TestSink>();
    Engine e(syms(), {}, *sink);
    uint32_t a = e.add_session("A");
    e.start_of_day(1);
    e.on_enter(a, enter("a1", 'B', 500, 1500000), 2);
    sink->clear();
    ouch::CancelOrder c; c.token = ouch::Token::from("a1"); c.shares = 200;  // keep 200
    e.on_cancel(a, c, 3);
    CHECK_EQ(types(*sink), std::string("X"));
    CHECK_EQ(sink->privs.back().shares, 300u);
    c.shares = 0; e.on_cancel(a, c, 4);
    CHECK_EQ(types(*sink), std::string("XD"));
    CHECK_EQ(e.best_bid(1), 0u);
    e.on_cancel(a, c, 5);
    CHECK_EQ(sink->privs.back().type, 'J'); CHECK_EQ(sink->privs.back().extra, 'T');
}

TEST(replace_loses_priority) {
    auto sink = std::make_unique<TestSink>();
    Engine e(syms(), {}, *sink);
    uint32_t a = e.add_session("A"), b = e.add_session("B"), c = e.add_session("C");
    e.start_of_day(1);
    e.on_enter(a, enter("a1", 'S', 100, 1500000), 2);
    e.on_enter(b, enter("b1", 'S', 100, 1500000), 3);
    sink->clear();
    ouch::ReplaceOrder r; r.existing = ouch::Token::from("a1"); r.replacement = ouch::Token::from("a2"); r.shares = 100; r.price = 1500000;
    e.on_replace(a, r, 4);
    CHECK_EQ(types(*sink), std::string("U"));
    CHECK_EQ(sink->privs.back().type, 'U');
    sink->clear();
    e.on_enter(c, enter("c1", 'B', 100, 1500000), 5);
    REQUIRE(sink->privs.size() >= 2);
    bool b1_filled = false;
    for (auto& p : sink->privs) if (p.type == 'E' && p.token == ouch::Token::from("b1")) b1_filled = true;
    CHECK(b1_filled);  // b1 is now first in the queue
    // replacing an unknown token, and reusing a token
    e.on_replace(a, r, 6);
    CHECK_EQ(sink->privs.back().extra, 'D');
}

TEST(replace_marketable_becomes_delete_then_trade) {
    auto sink = std::make_unique<TestSink>();
    Engine e(syms(), {}, *sink);
    uint32_t a = e.add_session("A"), b = e.add_session("B");
    e.start_of_day(1);
    e.on_enter(a, enter("a1", 'S', 100, 1500100), 2);
    e.on_enter(b, enter("b1", 'B', 300, 1499900), 3);
    sink->clear();
    ouch::ReplaceOrder r; r.existing = ouch::Token::from("b1"); r.replacement = ouch::Token::from("b2"); r.shares = 300; r.price = 1500100;
    e.on_replace(b, r, 4);
    CHECK_EQ(types(*sink), std::string("DEA"));  // D old, E against a1, A for the 200 remainder
    CHECK(!e.crossed(1));
    CHECK_EQ(e.best_bid(1), 1500100u);
}

TEST(self_trade_cancels_newest) {
    auto sink = std::make_unique<TestSink>();
    Engine e(syms(), {}, *sink);
    uint32_t a = e.add_session("A");
    e.start_of_day(1);
    e.on_enter(a, enter("a1", 'S', 100, 1500000), 2);
    sink->clear();
    e.on_enter(a, enter("a2", 'B', 100, 1500000), 3);
    CHECK_EQ(types(*sink), std::string(""));
    CHECK_EQ(sink->privs.back().type, 'C'); CHECK_EQ(sink->privs.back().extra, 'S');
    CHECK_EQ(e.best_ask(1), 1500000u);
}

TEST(exchange_side_rejects) {
    auto sink = std::make_unique<TestSink>();
    Engine e(syms(), {}, *sink);
    uint32_t a = e.add_session("A");
    e.on_enter(a, enter("h", 'B', 100, 1500000), 1);
    CHECK_EQ(sink->privs.back().extra, 'H');  // not open yet
    e.start_of_day(1);
    e.on_enter(a, enter("x1", 'B', 100, 1500050), 2); CHECK_EQ(sink->privs.back().extra, 'X');  // not a tick multiple
    e.on_enter(a, enter("x2", 'B', 100, 0), 2); CHECK_EQ(sink->privs.back().extra, 'X');
    e.on_enter(a, enter("z1", 'B', 0, 1500000), 2); CHECK_EQ(sink->privs.back().extra, 'Z');
    e.on_enter(a, enter("z2", 'B', 1000001, 1500000), 2); CHECK_EQ(sink->privs.back().extra, 'Z');
    e.on_enter(a, enter("r1", 'B', 100, 1700000), 2); CHECK_EQ(sink->privs.back().extra, 'R');  // > 10% collar
    e.on_enter(a, enter("s1", 'B', 100, 1500000, ouch::kTifDay, "NOPE"), 2); CHECK_EQ(sink->privs.back().extra, 'S');
    e.on_enter(a, enter("ok", 'B', 100, 1500000), 2); CHECK_EQ(sink->privs.back().type, 'A');
    e.on_enter(a, enter("ok", 'B', 100, 1500000), 2); CHECK_EQ(sink->privs.back().extra, 'D');  // duplicate token
}

TEST(cancel_all_on_disconnect) {
    auto sink = std::make_unique<TestSink>();
    Engine e(syms(), {}, *sink);
    uint32_t a = e.add_session("A");
    e.start_of_day(1);
    e.on_enter(a, enter("a1", 'B', 100, 1500000), 2);
    e.on_enter(a, enter("a2", 'S', 100, 1500100), 2);
    e.on_enter(a, enter("a3", 'B', 100, 421000, ouch::kTifDay, "BRAVO"), 2);
    sink->clear();
    e.cancel_all(a, 'D', 3);
    CHECK_EQ(types(*sink), std::string("DDD"));
    CHECK_EQ(int(sink->privs.size()), 3);
    for (auto& p : sink->privs) CHECK_EQ(p.extra, 'D');
    CHECK_EQ(e.resting_orders(), 0ULL);
}

// Property test: random flow; after every order the touched book rebuilt from ITCH equals the
// engine's; quantity conservation holds; the book is never crossed.
TEST(property_itch_rebuild_matches_engine) {
    long n_orders = 1000000;
    if (const char* s = std::getenv("TTT_ENGINE_ORDERS")) n_orders = std::atol(s);
    auto sink = std::make_unique<TestSink>();
    sink->record = false;
    std::vector<exch::SymbolInfo> sy;
    const char* names[] = {"ALPHA", "BRAVO", "CHRLY", "DELTA", "ECHOO", "FXTRT", "GOLFF", "HOTEL"};
    uint32_t px0[] = {1500000, 421000, 3105500, 770000, 123400, 2200000, 955000, 5012500};
    for (int i = 0; i < 8; ++i) sy.push_back({itch::Stock::from(names[i]), px0[i], 100});
    Engine e(sy, {}, *sink);
    const int kSess = 10;
    for (int i = 0; i < kSess; ++i) e.add_session("S" + std::to_string(i));
    e.start_of_day(1);
    Rng r(2024);
    std::vector<std::vector<std::string>> live(kSess);
    uint64_t tok = 0, mismatches = 0, crossed = 0;
    for (long i = 0; i < n_orders; ++i) {
        uint32_t s = uint32_t(r.below(kSess));
        int li = int(r.below(8));
        uint16_t loc = uint16_t(li + 1);
        uint32_t ref = e.last_trade(loc) ? e.last_trade(loc) : px0[li];
        auto rand_px = [&] { int64_t t = int64_t(ref / 100) + r.range(-20, 20); return uint32_t(std::max<int64_t>(1, t) * 100); };
        double u = r.uniform();
        auto& lv = live[s];
        if (u < 0.55 || lv.empty()) {
            std::string t = "T" + std::to_string(++tok);
            ouch::EnterOrder m = enter(t.c_str(), r.chance(0.5) ? 'B' : 'S', uint32_t(100 * r.range(1, 5)), rand_px(),
                                       r.chance(0.2) ? ouch::kTifIoc : ouch::kTifDay, names[li]);
            e.on_enter(s, m, uint64_t(i + 2));
            lv.push_back(t);
        } else if (u < 0.85) {
            size_t k = r.below(lv.size());
            ouch::CancelOrder c; c.token = ouch::Token::from(lv[k]); c.shares = r.chance(0.7) ? 0 : 100;
            e.on_cancel(s, c, uint64_t(i + 2));
            if (c.shares == 0) { lv[k] = lv.back(); lv.pop_back(); }
        } else {
            size_t k = r.below(lv.size());
            std::string t = "T" + std::to_string(++tok);
            ouch::ReplaceOrder m; m.existing = ouch::Token::from(lv[k]); m.replacement = ouch::Token::from(t);
            m.shares = uint32_t(100 * r.range(1, 5)); m.price = rand_px();
            e.on_replace(s, m, uint64_t(i + 2));
            lv[k] = t;
        }
        if (lv.size() > 200) lv.erase(lv.begin(), lv.begin() + 100);  // forget old tokens (may be dead anyway)
        if (e.book_hash(loc) != sink->bb.hash(loc)) ++mismatches;
        if (e.crossed(loc)) ++crossed;
        if (i % 10000 == 0) {
            for (uint16_t l = 1; l <= 8; ++l) if (e.book_hash(l) != sink->bb.hash(l)) ++mismatches;
            auto& st = e.stats();
            CHECK_EQ(st.entered_shares, st.executed_shares * 2 + st.cancelled_shares + e.resting_shares());
        }
    }
    auto& st = e.stats();
    std::printf("  orders %ld fills %llu resting %llu rejects %llu\n", n_orders, (unsigned long long)st.fills,
                (unsigned long long)e.resting_orders(), (unsigned long long)st.rejects);
    CHECK_EQ(mismatches, 0ULL);
    CHECK_EQ(crossed, 0ULL);
    CHECK_EQ(sink->app.bad, 0);
    CHECK_EQ(st.entered_shares, st.executed_shares * 2 + st.cancelled_shares + e.resting_shares());
    CHECK_EQ(sink->bb.resting_orders(), e.resting_orders());
    CHECK(st.fills > 1000);
    // Position conservation: net positions sum to zero per symbol.
    for (uint16_t l = 1; l <= 8; ++l) {
        int64_t sum = 0; for (int s = 0; s < kSess; ++s) sum += e.session(uint32_t(s)).position[l];
        CHECK_EQ(sum, 0);
    }
}
