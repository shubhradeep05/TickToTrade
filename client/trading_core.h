// TradingCore: everything T2 owns - books, signals/strategy, order manager, positions, risk,
// kill switch (single-writer principle, DD-35). The same code runs live and in the backtester;
// only the edges are swapped (DD-52):
//   Sink::send(const OrderRequest&) -> bool   live: push to order_q;  sim: SimExchange
//   Sink::tsc() -> uint64_t                   live: rdtsc;            sim: 0 (no latency points)
//   Sink::log(event, a0..a5)                  live: logger ring;      sim: order log hash
//   Sink::decision(seq, loc, Desired)         desired-state changes (live vs sim comparison)
//   Sink::request_resync()                    ask T1 for a snapshot (book found inconsistent)
#pragma once
#include <cinttypes>
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

#include "client/book_builder.h"
#include "client/md_event.h"
#include "client/order_manager.h"
#include "client/positions.h"
#include "client/risk.h"
#include "client/sequencer.h"
#include "client/strategy.h"
#include "client/types.h"
#include "common/atomic_stats.h"
#include "common/clock.h"
#include "common/histogram.h"

namespace ttt::client {

// Log event ids (formatted by the logger thread, DD-10).
enum LogEv : uint16_t {
    EV_ORDER_NEW = 1, EV_ORDER_CANCEL, EV_ORDER_REPLACE, EV_ACCEPTED, EV_EXECUTED, EV_CANCELED, EV_REJECTED, EV_REPLACED,
    EV_RISK_REJECT, EV_KILL, EV_KILL_RESET, EV_PULL, EV_UNPULL, EV_FEED_STATE, EV_GAP, EV_RECOVERED, EV_SNAPSHOT,
    EV_GW_UP, EV_GW_DOWN, EV_UNKNOWN_REF, EV_CROSSED, EV_ACK_TIMEOUT, EV_ILLEGAL, EV_MDQ_FULL, EV_EOD, EV_ORPHAN, EV_DECISION
};
inline std::vector<std::pair<uint16_t, const char*>> log_formats() {
    return {{EV_ORDER_NEW, "NEW id=%llu loc=%llu side=%llu px=%llu qty=%llu seq=%llu"},
            {EV_ORDER_CANCEL, "CANCEL id=%llu loc=%llu"},
            {EV_ORDER_REPLACE, "REPLACE id=%llu -> %llu px=%llu qty=%llu"},
            {EV_ACCEPTED, "ACCEPTED id=%llu ref=%llu"},
            {EV_EXECUTED, "EXECUTED id=%llu qty=%llu px=%llu liq=%llu pos=%lld"},
            {EV_CANCELED, "CANCELED id=%llu dec=%llu reason=%llu"},
            {EV_REJECTED, "REJECTED id=%llu reason=%llu"},
            {EV_REPLACED, "REPLACED id=%llu -> %llu ref=%llu"},
            {EV_RISK_REJECT, "RISK_REJECT reason=%llu loc=%llu side=%llu px=%llu qty=%llu"},
            {EV_KILL, "KILL reason=%llu active_orders=%llu"},
            {EV_KILL_RESET, "KILL_RESET"},
            {EV_PULL, "PULL_QUOTES reason=%llu"},
            {EV_UNPULL, "QUOTES_ON"},
            {EV_FEED_STATE, "FEED_STATE state=%llu stale=%llu expected_seq=%llu"},
            {EV_GAP, "GAP seq=%llu count=%llu"},
            {EV_RECOVERED, "RECOVERED gap_ns=%llu"},
            {EV_SNAPSHOT, "SNAPSHOT_LOADED next_seq=%llu orders=%llu load_us=%llu"},
            {EV_GW_UP, "GATEWAY_UP next_seq=%llu"},
            {EV_GW_DOWN, "GATEWAY_DOWN"},
            {EV_UNKNOWN_REF, "UNKNOWN_REF ref=%llu seq=%llu"},
            {EV_CROSSED, "CROSSED loc=%llu bid=%llu ask=%llu"},
            {EV_ACK_TIMEOUT, "ACK_TIMEOUT id=%llu"},
            {EV_ILLEGAL, "ILLEGAL_TRANSITION id=%llu state=%llu event=%llu"},
            {EV_MDQ_FULL, "MD_QUEUE_FULL -> resync"},
            {EV_EOD, "EOD written expected_seq=%llu"},
            {EV_ORPHAN, "ORPHAN exec token=%llu kind=%llu"},
            {EV_DECISION, "DECISION seq=%llu loc=%llu bid=%llu bq=%llu ask=%llu aq=%llu"}};
}

// MdKind extension used only between T1 and T2.
constexpr MdKind kMdEndOfSession = MdKind(100);

struct CoreConfig {
    std::string name = "A";
    std::vector<std::string> trade_symbols;
    StratParams strat;
    RiskLimits risk;
    FeeModel fees;
    uint64_t min_quote_life_ns = 1000000;
    uint32_t requote_ticks = 1;
    double requote_size_frac = 0.2;
    uint64_t ack_timeout_ns = 500000000;
    uint64_t gw_down_kill_ns = 10000000000ULL;
    int64_t max_daily_loss = 5000LL * 10000;  // price units
    uint64_t max_rejects_per_min = 50;
    uint64_t unpull_cooldown_ns = 500000000;
    uint64_t pull_grace_ns = 5000000;  // hold (not pull) quotes for short gaps
    uint16_t max_symbols = 64;
    uint32_t max_orders = 4096;
    uint64_t token_base = 1;   // first token id (live: derived from start time so restarts never reuse a token)
    std::string eod_path;
    std::string user;
    bool conflate = true;      // strategy once per symbol per drained md batch (OPT-06)
    uint32_t book_max_orders = 65536;  // sized to the working set (OPT-01); full -> counted + resync
};

template <class Sink>
class TradingCore {
public:
    TradingCore(const CoreConfig& cfg, Sink& sink, const TscClock* clk)
        : cfg_(cfg), sink_(sink), clk_(clk), books_(cfg.max_symbols, cfg.book_max_orders, 4096), om_(cfg.max_orders, cfg.max_symbols),
          pos_(cfg.max_symbols), names_(size_t(cfg.max_symbols) + 1), enabled_(size_t(cfg.max_symbols) + 1, false),
          last_desired_(size_t(cfg.max_symbols) + 1), stats_(512) {
        pos_.set_fees(cfg.fees);
        for (auto* h : {&h_queue_md_, &h_book_, &h_strategy_, &h_risk_, &h_exch_reaction_, &h_book_all_}) *h = std::make_unique<Histogram>();
        setup_stats();
    }
    void start(uint64_t now) { risk_.init(cfg_.risk, cfg_.max_symbols, now); started_ = now; next_token_ = cfg_.token_base; }
    void trip_exec_queue_full(uint64_t now) { trip(KillReason::ExecQueueFull, now); }

    // ======================= market data (from md_q) ==================================
    void on_md(const MdEvent& ev, uint64_t now, uint64_t t2_tsc) {
        switch (ev.kind) {
            case MdKind::Add: book_result(books_.add(ev.locate, ev.ref, ev.side, ev.price, ev.shares), ev); break;
            case MdKind::Exec: book_result(books_.reduce(ev.ref, ev.shares), ev); break;
            case MdKind::Cancel: book_result(books_.reduce(ev.ref, ev.shares), ev); break;
            case MdKind::Delete: book_result(books_.del(ev.ref), ev); break;
            case MdKind::Replace: book_result(books_.replace(ev.ref, ev.new_ref, ev.shares, ev.price), ev); break;
            case MdKind::Reset:
                books_.clear(); book_ready_ = false; ++resets_;
                for (int i = 0; i < dirty_n_; ++i) dirty_[dirty_list_[i]].set = false;
                dirty_n_ = 0;
                return;
            case MdKind::State: {
                feed_state_ = FeedState(ev.shares); stale_ = ev.price != 0;
                sink_.log(EV_FEED_STATE, uint64_t(feed_state_), stale_, ev.seq);
                update_pull(now);
                return;
            }
            case MdKind::SnapshotDone: book_ready_ = true; ++snapshots_; sink_.log(EV_SNAPSHOT, ev.seq, ev.shares, ev.price); return;
            case MdKind::System:
                if (ev.side == 'M' || ev.side == 'E' || ev.side == 'C') { market_closed_ = true; update_pull(now); }
                if (ev.side == 'Q') { market_closed_ = false; update_pull(now); }
                return;
            case MdKind::Directory: {
                if (ev.locate == 0 || ev.locate > cfg_.max_symbols) return;
                char nm[9] = {}; std::memcpy(nm, &ev.ref, 8);
                std::string s(nm); while (!s.empty() && s.back() == ' ') s.pop_back();
                names_[ev.locate] = s;
                for (auto& t : cfg_.trade_symbols) if (t == s) enabled_[ev.locate] = true;
                return;
            }
            default:
                if (ev.kind == kMdEndOfSession) {
                    eos_seq_ = ev.seq; eos_gaps_ = ev.shares; eos_recovered_ = ev.price; eos_seen_ = true;
                    write_eod();
                }
                return;
        }
        if (ev.from_snapshot) return;
        uint16_t loc = ev.locate;
        uint64_t t3 = sink_.tsc();
        if (books_.crossed(loc)) { ++crossed_; sink_.log(EV_CROSSED, loc, books_.top(loc).bid, books_.top(loc).ask); }
        if (loc <= cfg_.max_symbols && enabled_[loc]) {
            if (!cfg_.conflate) { on_book_update(loc, ev, now, t2_tsc, t3); return; }
            // Conflation: remember the latest update per symbol; the strategy runs once per
            // symbol per drained batch (flush_updates), on the newest book state.
            Dirty& d = dirty_[loc];
            if (!d.set) { d.set = true; dirty_list_[dirty_n_++] = loc; }
            d.ev = ev; d.t2 = t2_tsc; d.t3 = t3;
        } else if (t2_tsc && clk_) h_book_all_->record(clk_->ticks_to_ns(t3 - t2_tsc));
    }
    // Run the strategy for every symbol touched since the last flush (no-op without conflation).
    void flush_updates(uint64_t now) {
        for (int i = 0; i < dirty_n_; ++i) {
            uint16_t loc = dirty_list_[i];
            Dirty& d = dirty_[loc];
            d.set = false;
            on_book_update(loc, d.ev, now, d.t2, sink_.tsc());
        }
        dirty_n_ = 0;
    }
    // T1 says the feed is broken (md_q overflowed; a resync is pending): never trade on it.
    void set_feed_broken(bool b, uint64_t now) { if (b != broken_) { broken_ = b; update_pull(now); } }

    // ======================= executions (from exec_q) =================================
    void on_exec(const ExecEvent& e, uint64_t now) {
        switch (e.kind) {
            case ExecKind::Accepted: {
                uint32_t idx = om_.find(e.token_id);
                if (idx == kNone) {
                    if (!e.token_id) { ++om_.stats_mut().orphan_events; return; }
                    idx = om_.adopt(e.token_id, e.locate, e.side, e.price, e.shares, e.ref, now);  // replayed after restart
                    if (e.token_id >= next_token_) next_token_ = e.token_id + 1;
                    if (idx != kNone) books_.mark_own(e.ref);
                    return;
                }
                ClientOrder& o = om_[idx];
                if (!transition(idx, OrdEvent::Accepted, now)) return;
                o.ref = e.ref; o.acked_ns = now;
                books_.mark_own(e.ref);
                if (o.trigger_itch_ts && e.ts > o.trigger_itch_ts) h_exch_reaction_->record(e.ts - o.trigger_itch_ts);
                sink_.log(EV_ACCEPTED, o.token_id, e.ref);
                break;
            }
            case ExecKind::Replaced: {
                uint32_t nidx = om_.find(e.token_id), oidx = om_.find(e.prev_token_id);
                if (nidx == kNone) {
                    if (!e.token_id) { ++om_.stats_mut().orphan_events; return; }
                    nidx = om_.adopt(e.token_id, e.locate, e.side, e.price, e.shares, e.ref, now);
                    if (e.token_id >= next_token_) next_token_ = e.token_id + 1;
                } else {
                    transition(nidx, OrdEvent::Accepted, now);
                    om_[nidx].acked_ns = now;
                }
                if (nidx != kNone) { om_[nidx].ref = e.ref; om_[nidx].price = e.price; om_[nidx].qty = e.shares; books_.mark_own(e.ref); }
                if (oidx != kNone) {
                    books_.unmark_own(om_[oidx].ref);
                    uint16_t loc = om_[oidx].locate; char side = om_[oidx].side;
                    bool was_working = om_.working(loc, side) == oidx;
                    transition(oidx, OrdEvent::Replaced, now);
                    if (was_working && nidx != kNone) om_.working(loc, side) = nidx;
                }
                sink_.log(EV_REPLACED, e.prev_token_id, e.token_id, e.ref);
                break;
            }
            case ExecKind::Executed: {
                uint32_t idx = om_.find(e.token_id);
                if (idx == kNone) { ++om_.stats_mut().orphan_events; sink_.log(EV_ORPHAN, e.token_id, 3); return; }
                ClientOrder& o = om_[idx];
                bool ok = om_.add_fill(idx, e.shares);
                pos_.on_fill(o.locate, o.side, e.shares, e.price, e.liquidity);
                ++fills_;
                sink_.log(EV_EXECUTED, o.token_id, e.shares, e.price, uint64_t(e.liquidity), uint64_t(pos_.position(o.locate)));
                if (!ok) { trip(KillReason::Overfill, now); return; }
                transition(idx, o.filled >= o.qty ? OrdEvent::ExecFull : OrdEvent::ExecPartial, now);
                if (std::llabs(pos_.position(o.locate)) > cfg_.risk.max_position) { ++position_breaches_; trip(KillReason::PositionBreach, now); }
                break;
            }
            case ExecKind::Canceled: {
                uint32_t idx = om_.find(e.token_id);
                if (idx == kNone) { ++om_.stats_mut().orphan_events; return; }
                books_.unmark_own(om_[idx].ref);
                transition(idx, OrdEvent::Canceled, now);
                sink_.log(EV_CANCELED, e.token_id, e.shares, uint64_t(e.reason));
                break;
            }
            case ExecKind::Rejected: {
                uint32_t idx = om_.find(e.token_id);
                sink_.log(EV_REJECTED, e.token_id, uint64_t(e.reason));
                ++exch_rejects_;
                note_reject(now);
                if (idx == kNone) return;
                ClientOrder& o = om_[idx];
                if (o.replaces) {  // a replacement was rejected: the original stays live
                    uint32_t oidx = om_.find(o.replaces);
                    if (oidx != kNone && om_[oidx].state == OrdState::PendingReplace) transition(oidx, OrdEvent::ReplaceRejected, now);
                }
                transition(idx, OrdEvent::Rejected, now);
                break;
            }
            case ExecKind::GwUp:
                if (e.reason == 'N') {  // new exchange session: every order of the old session is gone
                    ++exchange_sessions_;
                    while (om_.active_count()) { uint32_t idx = om_.active(0); books_.unmark_own(om_[idx].ref); om_.force_cancel(idx, now); }
                }
                gw_up_ = true; gw_down_since_ = 0; sink_.log(EV_GW_UP, e.aux); update_pull(now); break;
            case ExecKind::GwDown: gw_up_ = false; gw_down_since_ = now; sink_.log(EV_GW_DOWN); update_pull(now); break;
            case ExecKind::System: break;
        }
    }

    // ======================= timer (~1 ms) ============================================
    void on_timer(uint64_t now) {
        // ack timeouts -> UNKNOWN (never assume an order didn't reach the exchange)
        for (int i = 0; i < om_.active_count(); ++i) {
            uint32_t idx = om_.active(i);
            ClientOrder& o = om_[idx];
            if (o.state == OrdState::PendingNew && now - o.sent_ns > cfg_.ack_timeout_ns) {
                om_.apply(idx, OrdEvent::AckTimeout, now); ++ack_timeouts_; sink_.log(EV_ACK_TIMEOUT, o.token_id);
            }
        }
        if (!gw_up_ && gw_down_since_ && now - gw_down_since_ > cfg_.gw_down_kill_ns) trip(KillReason::GatewayDown, now);
        if (now - last_sweep_ >= 10000000) {  // 10 ms: loss check, pull cooldown, re-reconcile, orphan cleanup
            last_sweep_ = now;
            int64_t pnl = total_pnl();
            if (pnl < -cfg_.max_daily_loss) trip(KillReason::DailyLoss, now);
            update_pull(now);
            for (uint16_t l = 1; l <= cfg_.max_symbols; ++l) if (enabled_[l]) requote(l, now, nullptr);
            cancel_orphans(now);
        }
        if (!tradable() || pulled_) update_pull(now);  // 1 ms resolution for the pull grace
        if (kill_.tripped() && !kill_done_ns_ && om_.active_count() == 0) kill_done_ns_ = now;
        if (now - last_stats_ >= 100000000) { last_stats_ = now; publish_stats(now); }
    }

    // ======================= control ==================================================
    void manual_kill(uint64_t now) { trip(KillReason::Manual, now); }
    void reset_kill(uint64_t now) {
        if (!kill_.tripped()) return;
        kill_.reset(); kill_done_ns_ = 0; sink_.log(EV_KILL_RESET); update_pull(now);
    }
    void set_slow_strategy_ns(uint64_t ns) { slow_ns_ = ns; }
    void shutdown_cancel_all(uint64_t now) { trip(KillReason::Shutdown, now); }
    int active_orders() const { return om_.active_count(); }
    bool tradable() const { return feed_state_ == FeedState::Live && !stale_ && !broken_ && book_ready_ && gw_up_ && !market_closed_; }

    // ======================= end of day ===============================================
    void write_eod() {
        if (cfg_.eod_path.empty()) return;
        std::FILE* f = std::fopen(cfg_.eod_path.c_str(), "w");
        if (!f) return;
        std::fprintf(f, "name %s\nuser %s\nexpected_seq %" PRIu64 "\neos_seen %d\nexchange_sessions %" PRIu64 "\n", cfg_.name.c_str(),
                     cfg_.user.c_str(), eos_seq_, eos_seen_ ? 1 : 0, exchange_sessions_);
        for (uint16_t l = 1; l <= cfg_.max_symbols; ++l)
            if (!names_[l].empty()) std::fprintf(f, "hash %s %016" PRIx64 "\n", names_[l].c_str(), books_.hash(l));
        std::fprintf(f, "pos %s", cfg_.name.c_str());
        for (uint16_t l = 1; l <= cfg_.max_symbols; ++l) if (!names_[l].empty()) std::fprintf(f, " %s %" PRId64, names_[l].c_str(), pos_.position(l));
        std::fprintf(f, "\ncounters unrecovered_gaps %" PRIu64 " crossed_books %" PRIu64 " risk_breaches %" PRIu64 " unknown_refs %" PRIu64
                        " illegal_transitions %" PRIu64 " overfills %" PRIu64 "\n",
                     eos_gaps_ > eos_recovered_ ? eos_gaps_ - eos_recovered_ : 0, crossed_, position_breaches_, unknown_refs_,
                     om_.stats().illegal_transitions, om_.stats().overfills);
        std::fprintf(f, "pnl_units %" PRId64 " fills %" PRIu64 "\n", total_pnl(), fills_);
        std::fclose(f);
        sink_.log(EV_EOD, eos_seq_);
    }

    // accessors
    BookBuilder& books() { return books_; }
    const Positions& positions() const { return pos_; }
    const OrderManager& om() const { return om_; }
    const PreTradeRisk& risk() const { return risk_; }
    const KillSwitch& kill() const { return kill_; }
    AtomicStats& stats() { return stats_; }
    const std::string& name_of(uint16_t l) const { return names_[l]; }
    Histogram& h_queue_md() { return *h_queue_md_; }
    Histogram& h_book() { return *h_book_; }
    Histogram& h_strategy() { return *h_strategy_; }
    Histogram& h_risk() { return *h_risk_; }
    Histogram& h_exch_reaction() { return *h_exch_reaction_; }
    Histogram& h_book_all() { return *h_book_all_; }
    uint64_t crossed() const { return crossed_; }
    uint64_t unknown_refs() const { return unknown_refs_; }
    uint64_t fills() const { return fills_; }
    uint64_t orders_sent() const { return orders_sent_; }
    int64_t total_pnl() const {
        return pos_.total_pnl([&](uint16_t l) { Top t = books_.top(l); return (t.bid && t.ask) ? int64_t(t.bid + t.ask) / 2 : 0; });
    }

private:
    struct MdCtx { uint64_t seq, itch_ts, t0, t1, t2, t3, t4; };
    const char* stock_of(uint16_t loc) {
        static thread_local char buf[8];
        std::memset(buf, ' ', 8);
        const std::string& n = names_[loc];
        std::memcpy(buf, n.data(), n.size() < 8 ? n.size() : 8);
        return buf;
    }

    void book_result(Apply r, const MdEvent& ev) {
        if (r == Apply::Ok) return;
        if (r == Apply::UnknownRef && !ev.from_snapshot && feed_state_ == FeedState::Live) {
            // A missed message: the book is wrong. Treat as a gap -> snapshot (via T1).
            ++unknown_refs_; sink_.log(EV_UNKNOWN_REF, ev.ref, ev.seq);
            if (book_ready_) { book_ready_ = false; sink_.request_resync(); update_pull(0); }
        }
    }

    void on_book_update(uint16_t loc, const MdEvent& ev, uint64_t now, uint64_t t2, uint64_t t3) {
        if (slow_ns_) { uint64_t until = mono_ns() + slow_ns_; while (mono_ns() < until) {} }  // drill: slow strategy
        MdCtx c{ev.seq, ev.itch_ts, ev.t0_tsc, ev.t1_tsc, t2, t3, 0};
        requote(loc, now, &c);
        if (t2 && clk_) h_book_all_->record(clk_->ticks_to_ns(sink_.tsc() - t2));
    }

    StratInput strat_input(uint16_t loc) const {
        StratInput in;
        in.top = books_.top(loc);
        if (in.top.bid) in.own_bid_qty = books_.own_shares_at(loc, 'B', in.top.bid);
        if (in.top.ask) in.own_ask_qty = books_.own_shares_at(loc, 'S', in.top.ask);
        in.position = pos_.position(loc);
        in.tradable = tradable() && !kill_.tripped() && !pulled_;
        return in;
    }

    void requote(uint16_t loc, uint64_t now, MdCtx* c) {
        // Book possibly stale (short gap, within grace): never trade on it, but don't pull either.
        if (!tradable() && !pulled_ && !kill_.tripped()) return;
        Desired d = compute_quotes(strat_input(loc), cfg_.strat);
        if (c) c->t4 = sink_.tsc();
        Desired& last = last_desired_[loc];
        if (d.bid_px != last.bid_px || d.bid_qty != last.bid_qty || d.ask_px != last.ask_px || d.ask_qty != last.ask_qty) {
            sink_.decision(c ? c->seq : 0, loc, d);
            last = d;
        }
        imbalance_[loc % kImbSlots] = d.imbalance;
        reconcile_side(loc, 'B', d.bid_px, d.bid_qty, now, c);
        reconcile_side(loc, 'S', d.ask_px, d.ask_qty, now, c);
    }

    // DD-43 desired state -> actions; DD-44 hysteresis.
    void reconcile_side(uint16_t loc, char side, uint32_t px, uint32_t qty, uint64_t now, MdCtx* c) {
        uint32_t& w = om_.working(loc, side);
        if (w != kNone) {
            ClientOrder& o = om_[w];
            bool live = o.state == OrdState::Live || o.state == OrdState::Partial;
            if (!live) return;  // pending/unknown: wait for the exchange
            if (qty == 0) { send_cancel(w, now); return; }
            uint32_t tick = cfg_.strat.tick;
            uint32_t dpx = o.price > px ? o.price - px : px - o.price;
            uint32_t open = o.open_qty();
            double dq = open ? std::fabs(double(qty) - double(open)) / double(open) : 1.0;
            if ((dpx >= cfg_.requote_ticks * tick || dq > cfg_.requote_size_frac) && now - o.acked_ns >= cfg_.min_quote_life_ns)
                send_replace(w, px, qty, now, c);
            return;
        }
        if (qty == 0) return;
        uint32_t idx = send_new(loc, side, px, qty, now, c);
        if (idx != kNone) w = idx;
    }

    RiskContext risk_ctx(uint16_t loc, char side) const {
        RiskContext rc;
        rc.kill = kill_.tripped();
        rc.feed_tradable = feed_state_ == FeedState::Live && !stale_ && !broken_ && book_ready_;
        rc.symbol_enabled = loc <= cfg_.max_symbols && enabled_[loc];
        Top t = books_.top(loc);
        rc.mid = (t.bid && t.ask) ? (t.bid + t.ask) / 2 : (t.bid ? t.bid : t.ask);
        rc.own_best_opposite = om_.own_best(loc, side == 'B' ? 'S' : 'B');
        rc.position = pos_.position(loc);
        om_.open_qty(loc, rc.open_buy, rc.open_sell);
        uint64_t gross = om_.open_notional();
        for (uint16_t l = 1; l < pos_.size(); ++l) {
            int64_t p = pos_.position(l);
            if (!p) continue;
            Top tl = books_.top(l);
            uint64_t m = (tl.bid && tl.ask) ? (tl.bid + tl.ask) / 2 : (tl.bid ? tl.bid : tl.ask);
            gross += uint64_t(std::llabs(p)) * m;
        }
        rc.gross_notional = gross;
        rc.open_orders = om_.active_count();
        return rc;
    }

    uint32_t send_new(uint16_t loc, char side, uint32_t px, uint32_t qty, uint64_t now, MdCtx* c) {
        if (!gw_up_) return kNone;
        OrderRequest r{};
        r.type = ReqType::New; r.side = side; r.locate = loc; r.shares = qty; r.price = px; r.tif = ouch::kTifDay;
        std::memcpy(r.stock, stock_of(loc), 8);
        r.token_id = next_token_;
        RiskResult rr = risk_.check(r, risk_ctx(loc, side), now);
        if (rr != RiskResult::Ok) { on_risk_reject(rr, r); return kNone; }
        uint32_t idx = om_.create(r.token_id, loc, side, px, qty, now);
        if (idx == kNone) { risk_.count_external(RiskResult::OpenOrders); return kNone; }
        ++next_token_;
        if (c) { r.trigger_seq = c->seq; r.t0_tsc = c->t0; om_[idx].trigger_itch_ts = c->itch_ts; }
        r.t5_tsc = sink_.tsc();
        if (!sink_.send(r)) {  // order_q full: reject internally, never block T2
            risk_.count_external(RiskResult::QueueFull);
            om_.apply(idx, OrdEvent::Rejected, now);
            return kNone;
        }
        ++orders_sent_;
        record_latency(c, r.t5_tsc);
        sink_.log(EV_ORDER_NEW, r.token_id, loc, uint64_t(side), px, qty, c ? c->seq : 0);
        return idx;
    }
    void send_cancel(uint32_t idx, uint64_t now) {
        ClientOrder& o = om_[idx];
        if (o.state != OrdState::Live && o.state != OrdState::Partial) return;
        OrderRequest r{};
        r.type = ReqType::Cancel; r.side = o.side; r.locate = o.locate; r.token_id = o.token_id;
        r.t5_tsc = sink_.tsc();
        if (!sink_.send(r)) { risk_.count_external(RiskResult::QueueFull); return; }  // retried next sweep
        om_.apply(idx, OrdEvent::SendCancel, now);
        ++cancels_sent_;
        sink_.log(EV_ORDER_CANCEL, o.token_id, o.locate);
    }
    void send_replace(uint32_t idx, uint32_t px, uint32_t qty, uint64_t now, MdCtx* c) {
        if (!gw_up_) return;
        ClientOrder& o = om_[idx];
        OrderRequest r{};
        r.type = ReqType::Replace; r.side = o.side; r.locate = o.locate; r.shares = qty; r.price = px;
        std::memcpy(r.stock, stock_of(o.locate), 8);
        r.token_id = o.token_id; r.new_token_id = next_token_;
        RiskResult rr = risk_.check(r, risk_ctx(o.locate, o.side), now);
        if (rr != RiskResult::Ok) { on_risk_reject(rr, r); return; }
        uint32_t nidx = om_.create(r.new_token_id, o.locate, o.side, px, qty, now);
        if (nidx == kNone) { risk_.count_external(RiskResult::OpenOrders); return; }
        ClientOrder& oo = om_[idx];  // (pool storage is stable; re-take reference for clarity)
        ++next_token_;
        om_[nidx].replaces = oo.token_id;
        if (c) { r.trigger_seq = c->seq; r.t0_tsc = c->t0; om_[nidx].trigger_itch_ts = c->itch_ts; }
        r.t5_tsc = sink_.tsc();
        if (!sink_.send(r)) {
            risk_.count_external(RiskResult::QueueFull);
            om_.apply(nidx, OrdEvent::Rejected, now);
            return;
        }
        oo.replaced_by = r.new_token_id;
        om_.apply(idx, OrdEvent::SendReplace, now);
        ++replaces_sent_;
        record_latency(c, r.t5_tsc);
        sink_.log(EV_ORDER_REPLACE, r.token_id, r.new_token_id, px, qty);
    }

    void record_latency(MdCtx* c, uint64_t t5) {
        if (!c || !clk_ || !c->t1 || !c->t2) return;
        h_queue_md_->record(clk_->ticks_to_ns(c->t2 - c->t1));
        h_book_->record(clk_->ticks_to_ns(c->t3 - c->t2));
        h_strategy_->record(clk_->ticks_to_ns(c->t4 - c->t3));
        h_risk_->record(clk_->ticks_to_ns(t5 - c->t4));
    }

    void on_risk_reject(RiskResult rr, const OrderRequest& r) {
        last_risk_event_ = uint64_t(rr);
        sink_.log(EV_RISK_REJECT, uint64_t(rr), r.locate, uint64_t(r.side), r.price, r.shares);
    }

    bool transition(uint32_t idx, OrdEvent ev, uint64_t now) {
        OrdState before = om_[idx].state;
        if (!om_.apply(idx, ev, now)) { sink_.log(EV_ILLEGAL, om_[idx].token_id, uint64_t(before), uint64_t(ev)); return false; }
        return true;
    }

    void note_reject(uint64_t now) {
        // rolling one-minute window, in 60 one-second buckets
        uint64_t sec = now / 1000000000ULL;
        if (sec != rej_sec_) {
            uint64_t steps = sec - rej_sec_ > 60 ? 60 : sec - rej_sec_;
            for (uint64_t i = 1; i <= steps; ++i) rej_buckets_[(rej_sec_ + i) % 60] = 0;
            rej_sec_ = sec;
        }
        ++rej_buckets_[sec % 60];
        uint64_t total = 0; for (auto b : rej_buckets_) total += b;
        if (total > cfg_.max_rejects_per_min) trip(KillReason::RejectRate, now);
    }

    void trip(KillReason r, uint64_t now) {
        if (kill_.trip(r, now)) {
            sink_.log(EV_KILL, uint64_t(r), uint64_t(om_.active_count()));
            kill_done_ns_ = 0;
        }
        cancel_all(now);
    }
    void cancel_all(uint64_t now) {
        for (int i = 0; i < om_.active_count(); ++i) send_cancel(om_.active(i), now);
    }
    // Live orders that are not a symbol's working quote (e.g. adopted after a restart): cancel.
    void cancel_orphans(uint64_t now) {
        for (int i = 0; i < om_.active_count(); ++i) {
            uint32_t idx = om_.active(i);
            ClientOrder& o = om_[idx];
            if (o.state != OrdState::Live && o.state != OrdState::Partial) continue;
            if (om_.working(o.locate, o.side) == idx) continue;
            if (o.adopted || !enabled_[o.locate] || now - o.state_ns > 100000000ULL) send_cancel(idx, now);
        }
    }

    // Soft stop (DD-49): pull quotes while the feed is not tradable; resume after a cooldown.
    // Refinement of DD-27: a gap is normally recovered in well under a millisecond, so for the
    // first `pull_grace_ns` we HOLD (no new orders, quotes untouched); only a gap/staleness that
    // outlives the grace pulls the quotes. Kill and gateway-down pull immediately.
    void update_pull(uint64_t now) {
        bool bad = !tradable();
        if (bad && !untradable_since_) untradable_since_ = now ? now : 1;
        if (!bad) untradable_since_ = 0;
        bool hard = kill_.tripped() || !gw_up_ || market_closed_ || !book_ready_;
        bool want_pull = hard || (bad && now - untradable_since_ >= cfg_.pull_grace_ns);
        if (want_pull && !pulled_) {
            pulled_ = true; pulled_since_ = now; ++pulls_;
            sink_.log(EV_PULL, uint64_t(feed_state_) | (stale_ ? 16 : 0) | (gw_up_ ? 0 : 32) | (market_closed_ ? 64 : 0));
            for (uint16_t l = 1; l <= cfg_.max_symbols; ++l) if (enabled_[l]) requote(l, now, nullptr);  // -> cancels
        } else if (!want_pull && pulled_) {
            if (!clear_since_) clear_since_ = now;
            if (now - clear_since_ >= cfg_.unpull_cooldown_ns) { pulled_ = false; clear_since_ = 0; sink_.log(EV_UNPULL); }
        }
        if (want_pull) clear_since_ = 0;
    }

    void setup_stats() {
        const char* names[] = {"feed_state", "stale", "book_ready", "gw_up", "kill", "kill_reason", "pulled", "pulls",
                               "orders_sent", "cancels_sent", "replaces_sent", "fills", "exch_rejects", "risk_rejects", "open_orders",
                               "crossed", "unknown_refs", "illegal_transitions", "overfills", "ack_timeouts", "orphans", "adopted",
                               "pnl_units", "position_breaches", "resets", "snapshots", "kill_done_ms", "last_risk_event",
                               "market_closed", "resting_orders"};
        for (auto* n : names) stats_.add(n);
        for (size_t i = 1; i < size_t(RiskResult::Count); ++i) stats_.add(std::string("risk_") + to_string(RiskResult(i)));
        for (int s = 0; s < kDashSyms; ++s) {
            std::string p = "sym" + std::to_string(s) + "_";
            for (auto* f : {"loc", "name", "bid", "bid_qty", "bid_n", "ask", "ask_qty", "ask_n", "bid2", "bid2_qty", "ask2", "ask2_qty",
                            "pos", "realized", "unrealized", "fees", "my_bid", "my_bid_qty", "my_ask", "my_ask_qty", "q_ahead_bid",
                            "q_ahead_ask", "imbalance_e6", "fills"})
                stats_.add(p + f);
        }
    }
    void publish_stats(uint64_t now) {
        int i = 0;
        uint64_t v[] = {uint64_t(feed_state_), stale_, book_ready_, gw_up_, kill_.tripped(), uint64_t(kill_.reason()), pulled_, pulls_,
                        orders_sent_, cancels_sent_, replaces_sent_, fills_, exch_rejects_, risk_.total_rejects(),
                        uint64_t(om_.active_count()), crossed_, unknown_refs_, om_.stats().illegal_transitions, om_.stats().overfills,
                        ack_timeouts_, om_.stats().orphan_events, om_.stats().adopted, uint64_t(total_pnl()), position_breaches_,
                        resets_, snapshots_, kill_done_ns_ && kill_.at() ? (kill_done_ns_ - kill_.at()) / 1000000 : 0, last_risk_event_,
                        market_closed_, books_.resting_orders()};
        for (uint64_t x : v) stats_.set(i++, x);
        for (size_t r = 1; r < size_t(RiskResult::Count); ++r) stats_.set(i++, risk_.count(RiskResult(r)));
        int s = 0;
        for (uint16_t l = 1; l <= cfg_.max_symbols && s < kDashSyms; ++l) {
            if (names_[l].empty()) continue;
            Top t = books_.top(l);
            const SymbolBook& b = books_.book(l);
            auto* b2 = b.bids.level(1); auto* a2 = b.asks.level(1);
            uint64_t nm = 0; std::memcpy(&nm, names_[l].data(), std::min<size_t>(8, names_[l].size()));
            const SymPos& sp = pos_[l];
            int64_t mid = (t.bid && t.ask) ? int64_t(t.bid + t.ask) / 2 : 0;
            uint32_t wb = om_.working(l, 'B'), wa = om_.working(l, 'S');
            const ClientOrder* ob = wb != kNone ? &om_[wb] : nullptr;
            const ClientOrder* oa = wa != kNone ? &om_[wa] : nullptr;
            const OwnOrder* qb = ob ? books_.own(ob->ref) : nullptr;
            const OwnOrder* qa = oa ? books_.own(oa->ref) : nullptr;
            uint64_t sv[] = {l, nm, t.bid, t.bid_qty, t.bid_n, t.ask, t.ask_qty, t.ask_n, b2 ? b2->price : 0, b2 ? b2->shares : 0,
                             a2 ? a2->price : 0, a2 ? a2->shares : 0, uint64_t(sp.position), uint64_t(sp.realized),
                             uint64_t(mid ? sp.unrealized(mid) : 0), uint64_t(sp.fees), ob ? ob->price : 0, ob ? ob->open_qty() : 0,
                             oa ? oa->price : 0, oa ? oa->open_qty() : 0, qb && qb->in_book ? qb->ahead : ~0ULL,
                             qa && qa->in_book ? qa->ahead : ~0ULL, uint64_t(int64_t(imbalance_[l % kImbSlots] * 1e6)), sp.fills};
            for (uint64_t x : sv) stats_.set(i++, x);
            ++s;
        }
        (void)now;
    }

    struct Dirty { bool set = false; MdEvent ev{}; uint64_t t2 = 0, t3 = 0; };
    std::vector<Dirty> dirty_ = std::vector<Dirty>(1024);
    uint16_t dirty_list_[1024] = {};
    int dirty_n_ = 0;
    bool broken_ = false;
    static constexpr int kDashSyms = 8;
    static constexpr int kImbSlots = 64;
    CoreConfig cfg_;
    Sink& sink_;
    const TscClock* clk_;
    BookBuilder books_;
    OrderManager om_;
    Positions pos_;
    PreTradeRisk risk_;
    KillSwitch kill_;
    std::vector<std::string> names_;
    std::vector<bool> enabled_;
    std::vector<Desired> last_desired_;
    AtomicStats stats_;
    std::unique_ptr<Histogram> h_queue_md_, h_book_, h_strategy_, h_risk_, h_exch_reaction_, h_book_all_;
    double imbalance_[kImbSlots] = {};
    FeedState feed_state_ = FeedState::Init;
    bool stale_ = false, book_ready_ = false, gw_up_ = false, market_closed_ = false, pulled_ = true, eos_seen_ = false;
    uint64_t next_token_ = 1, started_ = 0, gw_down_since_ = 0, pulled_since_ = 0, clear_since_ = 0, last_sweep_ = 0, last_stats_ = 0;
    uint64_t orders_sent_ = 0, cancels_sent_ = 0, replaces_sent_ = 0, fills_ = 0, exch_rejects_ = 0, crossed_ = 0, unknown_refs_ = 0;
    uint64_t ack_timeouts_ = 0, position_breaches_ = 0, resets_ = 0, snapshots_ = 0, pulls_ = 0, kill_done_ns_ = 0, last_risk_event_ = 0;
    uint64_t slow_ns_ = 0, eos_seq_ = 0, untradable_since_ = 0, exchange_sessions_ = 1, eos_gaps_ = 0, eos_recovered_ = 0;
    uint64_t rej_buckets_[60] = {}, rej_sec_ = 0;
};

}  // namespace ttt::client
