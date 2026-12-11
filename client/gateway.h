// Gateway (T3): owns the SoupBinTCP order session and the OUCH wire state (DD-35).
//   order_q -> OUCH encode -> send()        (T6 popped, T7 send() returned)
//   SoupBinTCP sequenced replies -> ExecEvent -> exec_q (back to T2)
// If exec_q is ever full we must not lose a fill (DD-38): the gateway raises exec_overflow and
// T2 trips the kill switch.
#pragma once
#include <atomic>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "client/soup_client.h"
#include "client/types.h"
#include "common/clock.h"
#include "common/histogram.h"
#include "protocol/ouch_lite.h"

namespace ttt::client {

struct GatewayStats {
    uint64_t sent_new = 0, sent_cancel = 0, sent_replace = 0, not_logged_in = 0, exec_events = 0, exec_overflow = 0;
};

// Env: bool pop_order(OrderRequest&); bool push_exec(const ExecEvent&); uint64_t tsc();
template <class Env>
class Gateway {
public:
    Gateway(Env& env, const SoupClientConfig& sc, const char prefix[2], std::vector<std::string> symbols, const TscClock* clk)
        : env_(env), clk_(clk), symbols_(std::move(symbols)) {
        prefix_[0] = prefix[0]; prefix_[1] = prefix[1];
        soup_.init(sc);
        for (auto* h : {&h_queue_order_, &h_send_, &h_t2t_}) *h = std::make_unique<Histogram>();
    }

    void poll(uint64_t now) {
        soup_.poll(now, *this);
        OrderRequest r;
        int n = 0;
        uint64_t t6 = 0;
        while (n < 64 && env_.pop_order(r)) {
            if (!n) t6 = env_.tsc();
            send(r);
            pending_[n++] = r;
        }
        if (n) {
            soup_.flush();                 // bytes handed to the kernel
            uint64_t t7 = env_.tsc();
            if (clk_) {
                for (int i = 0; i < n; ++i) {
                    const OrderRequest& q = pending_[i];
                    if (q.t5_tsc) h_queue_order_->record(clk_->ticks_to_ns(t6 > q.t5_tsc ? t6 - q.t5_tsc : 0));
                    h_send_->record(clk_->ticks_to_ns(t7 - t6));
                    if (q.t0_tsc) h_t2t_->record(clk_->ticks_to_ns(t7 - q.t0_tsc));  // internal tick-to-trade
                }
            }
            soup_.mark_tx(now);
        }
    }

    void drop_connection(uint64_t now) { soup_.drop(now, *this); }
    void logout() { soup_.logout(); }
    void close() { soup_.close_now(); }
    SoupClient& soup() { return soup_; }
    const GatewayStats& stats() const { return st_; }
    Histogram& h_queue_order() { return *h_queue_order_; }
    Histogram& h_send() { return *h_send_; }
    Histogram& h_t2t() { return *h_t2t_; }
    bool exec_overflow() const { return st_.exec_overflow != 0; }

    // ---- SoupClient handler ----------------------------------------------------------------
    void on_logged_in(uint64_t next) {
        ExecEvent e{}; e.kind = ExecKind::GwUp; e.aux = next; e.reason = soup_.session_changed() ? 'N' : 0; push(e);
    }
    void on_disconnected() { ExecEvent e{}; e.kind = ExecKind::GwDown; push(e); }
    void on_login_rejected(char) {}
    void on_end_of_session() {}
    void on_sequenced(uint64_t, const uint8_t* p, size_t n) { ouch::decode_outbound(p, n, *this); }

    // ---- OUCH outbound -> ExecEvent ---------------------------------------------------------
    void on(const ouch::Accepted& m) {
        ExecEvent e{}; e.kind = ExecKind::Accepted; fill_common(e, m.token, m.side, m.stock, m.shares, m.price); e.ref = m.ref; e.ts = m.ts;
        e.reason = m.state; push(e);
    }
    void on(const ouch::Replaced& m) {
        ExecEvent e{}; e.kind = ExecKind::Replaced; fill_common(e, m.token, m.side, m.stock, m.shares, m.price); e.ref = m.ref; e.ts = m.ts;
        e.prev_token_id = parse_token(prefix_, m.previous); push(e);
    }
    void on(const ouch::Executed& m) {
        ExecEvent e{}; e.kind = ExecKind::Executed; e.token_id = parse_token(prefix_, m.token); e.shares = m.shares; e.price = m.price;
        e.liquidity = m.liquidity; e.match = m.match; e.ts = m.ts; push(e);
    }
    void on(const ouch::Canceled& m) {
        ExecEvent e{}; e.kind = ExecKind::Canceled; e.token_id = parse_token(prefix_, m.token); e.shares = m.decrement; e.reason = m.reason;
        e.ts = m.ts; push(e);
    }
    void on(const ouch::Rejected& m) {
        ExecEvent e{}; e.kind = ExecKind::Rejected; e.token_id = parse_token(prefix_, m.token); e.reason = m.reason; e.ts = m.ts; push(e);
    }
    void on(const ouch::SystemEvent& m) { ExecEvent e{}; e.kind = ExecKind::System; e.reason = m.code; e.ts = m.ts; push(e); }

private:
    void fill_common(ExecEvent& e, const ouch::Token& t, char side, const itch::Stock& st, uint32_t sh, uint32_t px) {
        e.token_id = parse_token(prefix_, t); e.side = side; e.shares = sh; e.price = px;
        e.locate = 0;
        for (size_t i = 0; i < symbols_.size(); ++i) if (st.view() == symbols_[i]) { e.locate = uint16_t(i + 1); break; }
    }
    void push(const ExecEvent& e) {
        ++st_.exec_events;
        if (!env_.push_exec(e)) ++st_.exec_overflow;  // must never happen: T2 trips the kill switch
    }
    void send(const OrderRequest& r) {
        uint8_t b[ouch::kMaxLen];
        size_t n = 0;
        switch (r.type) {
            case ReqType::New: {
                ouch::EnterOrder m; m.token = make_token(prefix_, r.token_id); m.side = r.side; m.shares = r.shares;
                std::memcpy(m.stock.c, r.stock, 8); m.price = r.price; m.tif = r.tif;
                n = ouch::encode(m, b); ++st_.sent_new; break;
            }
            case ReqType::Cancel: {
                ouch::CancelOrder m; m.token = make_token(prefix_, r.token_id); m.shares = 0;
                n = ouch::encode(m, b); ++st_.sent_cancel; break;
            }
            case ReqType::Replace: {
                ouch::ReplaceOrder m; m.existing = make_token(prefix_, r.token_id); m.replacement = make_token(prefix_, r.new_token_id);
                m.shares = r.shares; m.price = r.price;
                n = ouch::encode(m, b); ++st_.sent_replace; break;
            }
        }
        if (!soup_.send_unsequenced(b, n)) {
            ++st_.not_logged_in;
            // Tell T2 a New/Replace never left, so it isn't left waiting for an ack. A failed
            // cancel is resolved by cancel-on-disconnect + the replay after reconnect.
            if (r.type != ReqType::Cancel) {
                ExecEvent e{}; e.kind = ExecKind::Rejected; e.reason = 'G';
                e.token_id = r.type == ReqType::Replace ? r.new_token_id : r.token_id;
                push(e);
            }
        }
    }

    Env& env_;
    const TscClock* clk_;
    std::vector<std::string> symbols_;
    char prefix_[2];
    SoupClient soup_;
    GatewayStats st_;
    OrderRequest pending_[64];
    std::unique_ptr<Histogram> h_queue_order_, h_send_, h_t2t_;
};

}  // namespace ttt::client
