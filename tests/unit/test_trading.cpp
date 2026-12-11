// Stage 7 unit tests: order state matrix (every illegal transition), positions/PnL, each of the
// 11 pre-trade risk checks, kill switch, strategy, token encoding, and TradingCore scenarios
// (fill after cancel, replace races, overfill -> kill, worst-case exposure).
#define TTT_TEST_MAIN
#include "common/test.h"

#include <algorithm>
#include <memory>
#include <vector>

#include "client/order_manager.h"
#include "client/positions.h"
#include "client/risk.h"
#include "client/strategy.h"
#include "client/trading_core.h"
#include "client/types.h"

using namespace ttt;
using namespace ttt::client;

TEST(order_state_matrix_every_transition) {
    // Legal transitions from the plan's diagram; everything else must be rejected.
    using S = OrdState; using E = OrdEvent;
    struct T { S s; E e; S n; };
    std::vector<T> legal = {
        {S::PendingNew, E::Accepted, S::Live}, {S::PendingNew, E::Rejected, S::Rejected}, {S::PendingNew, E::Canceled, S::Canceled},
        {S::PendingNew, E::AckTimeout, S::Unknown},
        {S::Live, E::ExecPartial, S::Partial}, {S::Live, E::ExecFull, S::Filled}, {S::Live, E::Canceled, S::Canceled},
        {S::Live, E::SendCancel, S::PendingCancel}, {S::Live, E::SendReplace, S::PendingReplace},
        {S::Partial, E::ExecPartial, S::Partial}, {S::Partial, E::ExecFull, S::Filled}, {S::Partial, E::Canceled, S::Canceled},
        {S::Partial, E::SendCancel, S::PendingCancel}, {S::Partial, E::SendReplace, S::PendingReplace},
        {S::PendingCancel, E::ExecPartial, S::PendingCancel}, {S::PendingCancel, E::ExecFull, S::Filled},
        {S::PendingCancel, E::Canceled, S::Canceled}, {S::PendingCancel, E::Rejected, S::Unknown},
        {S::PendingReplace, E::ExecPartial, S::PendingReplace}, {S::PendingReplace, E::ExecFull, S::Filled},
        {S::PendingReplace, E::Canceled, S::Canceled}, {S::PendingReplace, E::Replaced, S::Replaced},
        {S::PendingReplace, E::ReplaceRejected, S::Live},
        {S::Filled, E::Rejected, S::Filled}, {S::Filled, E::ReplaceRejected, S::Filled},
        {S::Canceled, E::Rejected, S::Canceled}, {S::Canceled, E::ReplaceRejected, S::Canceled},
        {S::Replaced, E::Rejected, S::Replaced},
        {S::Unknown, E::Accepted, S::Live}, {S::Unknown, E::ExecPartial, S::Partial}, {S::Unknown, E::ExecFull, S::Filled},
        {S::Unknown, E::Canceled, S::Canceled}, {S::Unknown, E::Rejected, S::Rejected},
    };
    int checked = 0, illegal = 0;
    for (size_t s = 0; s < size_t(S::Count); ++s)
        for (size_t e = 0; e < size_t(E::Count); ++e) {
            S want = S::Count;
            for (auto& t : legal) if (size_t(t.s) == s && size_t(t.e) == e) want = t.n;
            CHECK(next_state(S(s), E(e)) == want);
            ++checked; illegal += want == S::Count;
        }
    std::printf("  %d transitions checked, %d illegal\n", checked, illegal);
    // The OrderManager counts illegal transitions instead of applying them.
    OrderManager om(64, 8);
    uint32_t i = om.create(1, 1, 'B', 100, 100, 0);
    CHECK(!om.apply(i, OrdEvent::ExecFull, 1));  // fill before accept
    CHECK_EQ(om.stats().illegal_transitions, 1ULL);
    CHECK(om[i].state == OrdState::PendingNew);
}

TEST(order_manager_lifecycle_and_exposure) {
    OrderManager om(64, 8);
    uint32_t a = om.create(1, 1, 'B', 1000, 300, 0), b = om.create(2, 1, 'S', 1100, 200, 0), c = om.create(3, 2, 'B', 50, 100, 0);
    uint64_t buy, sell; om.open_qty(1, buy, sell);
    CHECK_EQ(buy, 300ULL); CHECK_EQ(sell, 200ULL);
    CHECK_EQ(om.active_count(), 3);
    CHECK_EQ(om.own_best(1, 'S'), 1100u);
    om.apply(a, OrdEvent::Accepted, 1);
    CHECK(om.add_fill(a, 100)); om.apply(a, OrdEvent::ExecPartial, 2);
    om.open_qty(1, buy, sell); CHECK_EQ(buy, 200ULL);
    om.apply(a, OrdEvent::SendCancel, 3);
    // Race 1: a fill arrives after we sent the cancel.
    CHECK(om.add_fill(a, 50)); CHECK(om.apply(a, OrdEvent::ExecPartial, 4));
    CHECK(om[a].state == OrdState::PendingCancel);
    CHECK(om.apply(a, OrdEvent::Canceled, 5));
    CHECK_EQ(om.active_count(), 2);
    // overfill detection
    om.apply(b, OrdEvent::Accepted, 6);
    CHECK(om.add_fill(b, 200));
    CHECK(!om.add_fill(b, 1));
    CHECK_EQ(om.stats().overfills, 1ULL);
    (void)c;
}

TEST(positions_and_pnl) {
    Positions p(4);
    p.set_fees({-20, 30});
    p.on_fill(1, 'B', 100, 1000000, 'A');  // buy 100 @ 100.00 (maker)
    p.on_fill(1, 'B', 100, 1010000, 'R');  // buy 100 @ 101.00 (taker)
    CHECK_EQ(p.position(1), 200);
    CHECK_EQ(p[1].avg_cost(), 1005000);
    p.on_fill(1, 'S', 50, 1020000, 'A');   // sell 50 @ 102.00: realized (102-100.5)*50 = $75
    CHECK_EQ(p[1].realized, 750000);
    CHECK_EQ(p.position(1), 150);
    p.on_fill(1, 'S', 250, 990000, 'R');   // sell 250 @ 99: close 150 (-1.5*150=-225$), open short 100
    CHECK_EQ(p.position(1), -100);
    CHECK_EQ(p[1].realized, 750000 - 2250000);
    CHECK_EQ(p[1].avg_cost(), 990000);
    CHECK_EQ(p[1].unrealized(980000), 100 * 10000);  // short 100 from 99 to 98 = +$100
    CHECK_EQ(p[1].fees, -20 * 100 + 30 * 100 - 20 * 50 + 30 * 250);
    p.on_fill(1, 'B', 100, 1000000, 'A');  // cover at 100: -$100
    CHECK_EQ(p.position(1), 0);
    CHECK_EQ(p[1].open_cost, 0);
    CHECK_EQ(p[1].realized, 750000 - 2250000 - 1000000);
}

static OrderRequest req(char side, uint32_t qty, uint32_t px, uint16_t loc = 1) {
    OrderRequest r{}; r.type = ReqType::New; r.side = side; r.shares = qty; r.price = px; r.locate = loc; return r;
}
static RiskContext ok_ctx() {
    RiskContext c; c.feed_tradable = true; c.symbol_enabled = true; c.mid = 1000000; return c;
}

TEST(risk_each_check) {
    PreTradeRisk r; RiskLimits l; r.init(l, 8, 0);
    uint64_t t = 1000000000;
    auto chk = [&](OrderRequest q, RiskContext c) { t += 10000000; return r.check(q, c, t); };
    CHECK(chk(req('B', 100, 1000000), ok_ctx()) == RiskResult::Ok);
    RiskContext c = ok_ctx(); c.kill = true;                     CHECK(chk(req('B', 100, 1000000), c) == RiskResult::Killed);
    c = ok_ctx(); c.feed_tradable = false;                       CHECK(chk(req('B', 100, 1000000), c) == RiskResult::FeedNotLive);
    c = ok_ctx(); c.symbol_enabled = false;                      CHECK(chk(req('B', 100, 1000000), c) == RiskResult::SymbolDisabled);
    CHECK(chk(req('B', 0, 1000000), ok_ctx()) == RiskResult::BadQty);
    CHECK(chk(req('B', 1001, 1000000), ok_ctx()) == RiskResult::BadQty);
    CHECK(chk(req('B', 100, 1000050), ok_ctx()) == RiskResult::BadTick);
    CHECK(chk(req('B', 100, 1000000 + 21 * 100), ok_ctx()) == RiskResult::Collar);
    CHECK(chk(req('B', 100, 1000000 + 20 * 100), ok_ctx()) == RiskResult::Ok);
    c = ok_ctx(); c.mid = 0;                                     CHECK(chk(req('B', 100, 1000000), c) == RiskResult::NoRefPrice);
    c = ok_ctx(); c.own_best_opposite = 1000000;                 CHECK(chk(req('B', 100, 1000000), c) == RiskResult::SelfCross);
    c = ok_ctx(); c.own_best_opposite = 1000100;                 CHECK(chk(req('B', 100, 1000000), c) == RiskResult::Ok);
    // DD-48: flat but with open buys -> worst case breaches
    c = ok_ctx(); c.position = 0; c.open_buy = 1950;             CHECK(chk(req('B', 100, 1000000), c) == RiskResult::Position);
    c = ok_ctx(); c.position = -1950;                            CHECK(chk(req('S', 100, 1000000), c) == RiskResult::Position);
    c = ok_ctx(); c.position = -1950;                            CHECK(chk(req('B', 100, 1000000), c) == RiskResult::Ok);
    c = ok_ctx(); c.gross_notional = l.max_notional;             CHECK(chk(req('B', 100, 1000000), c) == RiskResult::Notional);
    c = ok_ctx(); c.open_orders = 50;                            CHECK(chk(req('B', 100, 1000000), c) == RiskResult::OpenOrders);
    // duplicate guard: same side/price/qty within 1 ms
    CHECK(r.check(req('S', 300, 1000100, 2), ok_ctx(), t + 1) == RiskResult::Ok);
    CHECK(r.check(req('S', 300, 1000100, 2), ok_ctx(), t + 500000) == RiskResult::Duplicate);
    // rate limits: burst 20 per symbol
    PreTradeRisk r2; r2.init(l, 8, 0);
    int ok = 0, rate = 0;
    for (int i = 0; i < 40; ++i) {
        auto res = r2.check(req('B', 100, 1000000 + uint32_t(i % 2) * 100, 3), ok_ctx(), 5000 + uint64_t(i) * 2000000);
        ok += res == RiskResult::Ok; rate += res == RiskResult::RateSymbol;
    }
    CHECK(rate > 0); CHECK(ok >= 20);
    CHECK(r.total_rejects() > 0);
}

TEST(kill_switch_manual_reset_only) {
    KillSwitch k;
    CHECK(!k.tripped());
    CHECK(k.trip(KillReason::DailyLoss, 5));
    CHECK(!k.trip(KillReason::Manual, 6));  // first reason sticks
    CHECK(k.reason() == KillReason::DailyLoss);
    k.reset(); CHECK(!k.tripped());
}

TEST(strategy_quotes) {
    StratParams p;
    StratInput in; in.tradable = true;
    in.top.bid = 1000000; in.top.ask = 1000100; in.top.bid_qty = 500; in.top.ask_qty = 500;
    Desired d = compute_quotes(in, p);
    CHECK(d.any());
    CHECK(d.bid_px < in.top.ask && d.ask_px > in.top.bid);
    CHECK_EQ(d.bid_qty, 100u);
    // imbalance pushes fair up
    in.top.bid_qty = 1500; Desired up = compute_quotes(in, p);
    CHECK(up.imbalance > 0); CHECK(up.fair > d.fair);
    // own size at the bid is excluded (DD-46): 1500 total of which 1000 is ours -> balanced again
    in.own_bid_qty = 1000; Desired own = compute_quotes(in, p);
    CHECK(std::fabs(own.imbalance) < 1e-9);
    // inventory skew moves quotes down when long; at the limit we stop bidding
    in.own_bid_qty = 0; in.top.bid_qty = 500; in.position = 1000;
    Desired skew = compute_quotes(in, p); CHECK(skew.fair < d.fair);
    in.position = 2000; Desired lim = compute_quotes(in, p); CHECK_EQ(lim.bid_qty, 0u);
    // stale / wide spread -> no quote
    in.position = 0; in.tradable = false; CHECK(!compute_quotes(in, p).any());
    in.tradable = true; in.top.ask = 1000000 + 13 * 100; CHECK(!compute_quotes(in, p).any());
}

TEST(token_roundtrip) {
    char pfx[2] = {'C', 'A'};
    for (uint64_t id : {1ULL, 35ULL, 36ULL, 123456789ULL, 4738381338321616895ULL}) {
        ouch::Token t = make_token(pfx, id);
        CHECK_EQ(parse_token(pfx, t), id);
    }
    char other[2] = {'C', 'B'};
    CHECK_EQ(parse_token(other, make_token(pfx, 5)), 0ULL);
    CHECK(make_token(pfx, 2623).view() == "CA00000000020V");  // 2623 = 2*36^2 + 0*36 + 31
}

// ---- TradingCore scenarios --------------------------------------------------------------
struct TestSink {
    std::vector<OrderRequest> sent;
    bool full = false;
    int resyncs = 0;
    bool send(const OrderRequest& r) { if (full) return false; sent.push_back(r); return true; }
    uint64_t tsc() const { return 0; }
    void log(uint16_t, uint64_t = 0, uint64_t = 0, uint64_t = 0, uint64_t = 0, uint64_t = 0, uint64_t = 0) {}
    void decision(uint64_t, uint16_t, const Desired&) {}
    void request_resync() { ++resyncs; }
};

struct CoreRig {
    TestSink sink;
    std::unique_ptr<TradingCore<TestSink>> core;
    uint64_t now = 1000000000;
    uint64_t ref = 1;
    CoreRig() {
        CoreConfig c; c.trade_symbols = {"ALPHA"}; c.max_symbols = 4; c.unpull_cooldown_ns = 0; c.min_quote_life_ns = 0;
        core = std::make_unique<TradingCore<TestSink>>(c, sink, nullptr);
        core->start(now);
        MdEvent d{}; d.kind = MdKind::Directory; d.locate = 1; std::memcpy(&d.ref, "ALPHA   ", 8); core->on_md(d, now, 0);
        MdEvent s{}; s.kind = MdKind::State; s.shares = uint32_t(FeedState::Live); core->on_md(s, now, 0);
        MdEvent sd{}; sd.kind = MdKind::SnapshotDone; core->on_md(sd, now, 0);
        ExecEvent up{}; up.kind = ExecKind::GwUp; core->on_exec(up, now);
        add('B', 1000000, 500); add('S', 1000100, 500);
        tick(20000000);
    }
    void add(char side, uint32_t px, uint32_t qty) {
        MdEvent e{}; e.kind = MdKind::Add; e.locate = 1; e.ref = 1000 + ref++; e.side = side; e.price = px; e.shares = qty; e.seq = ref;
        core->on_md(e, now, 0);
        core->flush_updates(now);
    }
    void tick(uint64_t dt) { for (uint64_t t = 0; t < dt; t += 1000000) { now += 1000000; core->on_timer(now); } }
    void accept(const OrderRequest& r) {
        ExecEvent e{}; e.kind = ExecKind::Accepted; e.token_id = r.token_id; e.locate = r.locate; e.side = r.side; e.price = r.price;
        e.shares = r.shares; e.ref = 900000 + r.token_id; core->on_exec(e, now);
    }
    void fill(uint64_t tok, uint32_t qty, uint32_t px) {
        ExecEvent e{}; e.kind = ExecKind::Executed; e.token_id = tok; e.shares = qty; e.price = px; e.liquidity = 'A'; core->on_exec(e, now);
    }
};

TEST(core_quotes_when_live_and_pulls_on_stale) {
    CoreRig r;
    REQUIRE(r.sink.sent.size() == 2);  // a bid and an ask
    for (auto& q : r.sink.sent) r.accept(q);
    CHECK_EQ(r.core->active_orders(), 2);
    // feed goes stale: within the grace we hold, after it we pull (cancel both)
    MdEvent s{}; s.kind = MdKind::State; s.shares = uint32_t(FeedState::Live); s.price = 1; r.core->on_md(s, r.now, 0);
    size_t before = r.sink.sent.size();
    r.tick(2000000);
    CHECK_EQ(r.sink.sent.size(), before);           // grace: nothing sent
    r.tick(10000000);
    int cancels = 0; for (size_t i = before; i < r.sink.sent.size(); ++i) cancels += r.sink.sent[i].type == ReqType::Cancel;
    CHECK_EQ(cancels, 2);
}

TEST(core_fill_after_cancel_and_overfill_kill) {
    CoreRig r;
    REQUIRE(r.sink.sent.size() >= 2);
    OrderRequest bid = r.sink.sent[0];
    for (auto& q : r.sink.sent) r.accept(q);
    r.core->manual_kill(r.now);  // -> cancel all
    CHECK(r.core->kill().tripped());
    // fill arrives after our cancel went out: still applied to the position
    r.fill(bid.token_id, 100, bid.price);
    CHECK_EQ(r.core->positions().position(1), bid.side == 'B' ? 100 : -100);
    // nothing new is sent while killed
    size_t n = r.sink.sent.size();
    r.add('B', 1000000, 300); r.tick(20000000);
    for (size_t i = n; i < r.sink.sent.size(); ++i) CHECK(r.sink.sent[i].type == ReqType::Cancel);
    // overfill (should-never-happen) is detected
    CoreRig r2;
    OrderRequest q = r2.sink.sent[0]; r2.accept(q);
    r2.fill(q.token_id, q.shares, q.price);
    r2.fill(q.token_id, 1, q.price);
    CHECK(r2.core->kill().tripped());
    CHECK(r2.core->kill().reason() == KillReason::Overfill || r2.core->om().stats().overfills > 0 || r2.core->om().stats().orphan_events > 0);
}

TEST(core_order_queue_full_rejects_internally) {
    CoreRig r;
    for (auto& q : r.sink.sent) r.accept(q);
    for (auto& q : r.sink.sent) r.fill(q.token_id, q.shares, q.price);  // both quotes filled -> requote needed
    r.sink.full = true;
    r.add('B', 1000000, 100);
    r.tick(20000000);
    CHECK(r.core->risk().count(RiskResult::QueueFull) > 0);
    CHECK_EQ(r.core->active_orders(), 0);  // nothing left pending forever
}

TEST(core_unknown_ref_requests_resync) {
    CoreRig r;
    MdEvent e{}; e.kind = MdKind::Delete; e.locate = 1; e.ref = 123456789; r.core->on_md(e, r.now, 0);
    CHECK_EQ(r.sink.resyncs, 1);
    CHECK_EQ(r.core->unknown_refs(), 1ULL);
}

TEST(terminal_self_loop_does_not_double_free) {
    // Regression: Filled + (late) Rejected is a legal self-loop; it must not retire the order
    // twice (that double-freed the pool slot and crashed the live client).
    OrderManager om(16, 4);
    std::vector<uint32_t> ids;
    for (uint64_t t = 1; t <= 200; ++t) {
        uint32_t i = om.create(t, 1, 'B', 100, 100, t);
        REQUIRE(i != kNone);
        om.apply(i, OrdEvent::Accepted, t);
        om.apply(i, OrdEvent::SendCancel, t);
        om.add_fill(i, 100);
        om.apply(i, OrdEvent::ExecFull, t);     // -> Filled (retired)
        om.apply(i, OrdEvent::Rejected, t);     // cancel rejected 'T' after the fill: benign
        om.apply(i, OrdEvent::Rejected, t);
    }
    CHECK_EQ(om.active_count(), 0);
    CHECK(om.pool_used() <= 16u);
    std::vector<uint32_t> seen;
    for (int k = 0; k < 8; ++k) { uint32_t i = om.create(1000 + uint64_t(k), 1, 'B', 1, 1, 0); REQUIRE(i != kNone); seen.push_back(i); }
    std::sort(seen.begin(), seen.end());
    CHECK(std::adjacent_find(seen.begin(), seen.end()) == seen.end());  // no index handed out twice
}

TEST(core_new_exchange_session_drops_old_orders) {
    // Regression: dropping the old session's orders on an exchange restart must terminate.
    CoreRig r;
    for (auto& q : r.sink.sent) r.accept(q);
    REQUIRE(r.core->active_orders() == 2);
    ExecEvent down{}; down.kind = ExecKind::GwDown; r.core->on_exec(down, r.now);
    ExecEvent up{}; up.kind = ExecKind::GwUp; up.reason = 'N'; r.core->on_exec(up, r.now);
    CHECK_EQ(r.core->active_orders(), 0);
}
