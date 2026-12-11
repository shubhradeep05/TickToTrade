#!/usr/bin/env python3
"""TickToTrade live dashboard (Step 10.2). Python standard library only (curses + mmap).

Reads the seqlock stats snapshots that the exchange and the clients publish in POSIX shared
memory (/dev/shm/ttt_exchange, /dev/shm/ttt_client_<name>). Each snapshot is
{uint64 seq; 56 pad; uint64 values[...]} and a sibling '.schema' file names every slot, so this
script never hard-codes the C++ layout. Seqlock read: read seq, copy, re-read seq; retry if odd
or changed (DD-40: readers never slow the writer).

keys: q quit | s next symbol | c next client | r reset rates
usage: dashboard.py [--clients A,B] [--once]
"""
import curses
import mmap
import os
import struct
import sys
import time

FEED = {0: "INIT", 1: "SNAPSHOT", 2: "LIVE", 3: "RECOVERING"}
SOUP = {0: "DISCONNECTED", 1: "CONNECTING", 2: "LOGIN_SENT", 3: "LOGGED_IN", 4: "RECONNECT_WAIT"}
KILL = ["none", "manual", "daily_loss", "reject_rate", "overfill", "exec_queue_full", "position_breach", "gateway_down", "shutdown"]
RISK = ["ok", "killed", "feed_not_live", "symbol_disabled", "bad_qty", "bad_tick", "collar", "no_ref_price", "self_cross",
        "position", "notional", "open_orders", "rate_symbol", "rate_global", "duplicate", "queue_full"]


def s64(v):
    return v - (1 << 64) if v >= (1 << 63) else v


def px(v):
    return f"{v / 10000:.2f}" if v else "-"


class Shm:
    def __init__(self, name):
        self.name = name
        self.mm = None
        self.names = []
        self.mtime = 0
        self.last_try = 0

    def _open(self):
        path = f"/dev/shm/{self.name}"
        schema = path + ".schema"
        try:
            st = os.stat(schema)
            if self.mm is not None and st.st_mtime == self.mtime:
                return True
            with open(schema) as f:
                self.names = [l.strip() for l in f if l.strip()]
            fd = os.open(path, os.O_RDONLY)
            size = os.fstat(fd).st_size
            self.mm = mmap.mmap(fd, size, prot=mmap.PROT_READ)
            os.close(fd)
            self.mtime = st.st_mtime
            return True
        except OSError:
            self.mm = None
            return False

    def read(self):
        now = time.time()
        if self.mm is None or now - self.last_try > 2:
            self.last_try = now
            if not self._open():
                return None
        n = len(self.names)
        for _ in range(100):
            s1 = struct.unpack_from("<Q", self.mm, 0)[0]
            if s1 & 1:
                continue
            vals = struct.unpack_from(f"<{n}Q", self.mm, 64)
            s2 = struct.unpack_from("<Q", self.mm, 0)[0]
            if s1 == s2 and s1 != 0:
                return dict(zip(self.names, vals))
        return None


def text(v):
    try:
        return v.to_bytes(8, "little").rstrip(b"\0").decode("ascii", "replace")
    except Exception:
        return "?"


class Dash:
    def __init__(self, clients):
        self.ex = Shm("ttt_exchange")
        self.clients = [(c, Shm(f"ttt_client_{c}")) for c in clients]
        self.sel_client = 0
        self.sel_sym = 0
        self.prev = {}
        self.rates = {}
        self.last_t = time.time()

    def rate(self, key, value):
        now = time.time()
        p = self.prev.get(key)
        self.prev[key] = (now, value)
        if p and now > p[0]:
            r = (value - p[1]) / (now - p[0])
            self.rates[key] = 0.7 * self.rates.get(key, r) + 0.3 * r
        return self.rates.get(key, 0.0)

    def lines(self, width):
        out = []
        e = self.ex.read()
        sess = (text(e["session_lo"]) + text(e["session_hi"])) if e else "-"
        out.append(("title", f" TickToTrade ── session {sess} ── {time.strftime('%H:%M:%S')} ".ljust(width, "─")))
        if e:
            ops = self.rate("ex_orders", e["orders_in"] + e["cancels_in"] + e["replaces_in"])
            mps = self.rate("ex_msgs", e["msgs_out"])
            out.append(("", f" EXCHANGE  orders/s {ops:9,.0f}   feed msg/s {mps:9,.0f}   seq {e['next_seq']:,}   rereq {e['rerequests']:,}"
                            f" (out-of-window {e['rerequest_out_of_window']}, rate-limited {e['rerequest_rate_limited']})"))
            out.append(("", f"           sessions {e['sessions_connected']}   resting {e['resting_orders']:,}   snapshots {e['snapshots']}"
                            f" (last {e['snapshot_orders_last']:,} orders in {e['snapshot_us_last'] / 1000:.1f} ms)   replayed {e['replayed']}"
                            + ("   ENDING" if e["ending"] else "")))
        else:
            out.append(("warn", " EXCHANGE  (no stats: not running?)"))
        snaps = []
        for name, shm in self.clients:
            c = shm.read()
            snaps.append((name, c))
            if not c:
                out.append(("warn", f" CLIENT {name}  (not running)"))
                continue
            st = FEED.get(c["t1_state"], "?") + (" STALE" if c["t1_stale"] else "")
            gaps, rec, snp = c["t1_gaps"], c["t1_gaps_recovered"], c.get("t1_gaps_to_snapshot", 0)
            open_gaps = gaps - rec - snp
            snap = f"snapshots {c['t1_snapshots_done']}"
            if c["t1_snapshot_orders_last"]:
                snap += f" (last {c['t1_snapshot_orders_last']:,} msgs, {c['t1_snapshot_us_last'] / 1000:.1f} ms)"
            style = "good" if c["t1_state"] == 2 and not c["t1_stale"] else "warn"
            out.append((style, f" CLIENT {name}  {st:16s} gaps {gaps} ({rec} recovered, {open_gaps} open)   recovery p99 "
                               f"{c['lat_recovery_p99'] / 1e6:.2f} ms   {snap}   gw {SOUP.get(c['t3_soup_state'], '?')}"))
        # symbol + latency panel for the selected client
        if snaps:
            name, c = snaps[self.sel_client % len(snaps)]
            out.append(("title", ""))
            if c:
                syms = [i for i in range(8) if c.get(f"sym{i}_loc")]
                if syms:
                    i = syms[self.sel_sym % len(syms)]
                    g = lambda f: c[f"sym{i}_{f}"]
                    sym = text(g("name"))
                    left = []
                    a2, a1, b1, b2 = (g("ask2"), g("ask2_qty")), (g("ask"), g("ask_qty")), (g("bid"), g("bid_qty")), (g("bid2"), g("bid2_qty"))
                    me_a = f"  <- me {g('my_ask_qty')} q:{g('q_ahead_ask')}" if g("my_ask") == a1[0] and g("my_ask_qty") and g("q_ahead_ask") < (1 << 62) else (f"  (me {px(g('my_ask'))})" if g("my_ask") else "")
                    me_b = f"  <- me {g('my_bid_qty')} q:{g('q_ahead_bid')}" if g("my_bid") == b1[0] and g("my_bid_qty") and g("q_ahead_bid") < (1 << 62) else (f"  (me {px(g('my_bid'))})" if g("my_bid") else "")
                    left.append(f"  ASK {px(a2[0]):>9} {a2[1]:>7,}")
                    left.append(f"  ASK {px(a1[0]):>9} {a1[1]:>7,} ({g('ask_n')}){me_a}")
                    spread = (a1[0] - b1[0]) / 10000 if a1[0] and b1[0] else 0
                    left.append(f"  --- spread {spread:.2f}  imbalance {s64(g('imbalance_e6')) / 1e6:+.2f} ---")
                    left.append(f"  BID {px(b1[0]):>9} {b1[1]:>7,} ({g('bid_n')}){me_b}")
                    left.append(f"  BID {px(b2[0]):>9} {b2[1]:>7,}")
                    right = ["LATENCY (µs)        p50     p99   p99.9"]
                    for seg, label in [("decode", "decode"), ("queue_md", "queue md->trade"), ("book", "book"), ("strategy", "strategy"),
                                       ("risk", "risk"), ("queue_order", "queue trade->gw"), ("send", "send"), ("t2t", "tick-to-trade"),
                                       ("k2u", "kernel->user"), ("exch_reaction", "exch-observed")]:
                        right.append(f"{label:16s} {c[f'lat_{seg}_p50'] / 1000:7.2f} {c[f'lat_{seg}_p99'] / 1000:7.2f} {c[f'lat_{seg}_p999'] / 1000:7.2f}")
                    out.append(("title", f" {sym} (client {name}) ".ljust(44, "─") + f"┬ client {name} ".ljust(width - 44, "─")))
                    for k in range(max(len(left), len(right))):
                        l = left[k] if k < len(left) else ""
                        r = right[k] if k < len(right) else ""
                        out.append(("", f"{l:44s}│ {r}"))
                # positions / risk
                out.append(("title", " POSITIONS / RISK ".ljust(width, "─")))
                row = []
                for i in range(8):
                    if not c.get(f"sym{i}_loc"):
                        continue
                    p = s64(c[f"sym{i}_pos"])
                    pnl = (s64(c[f"sym{i}_realized"]) + s64(c[f"sym{i}_unrealized"]) - s64(c[f"sym{i}_fees"])) / 10000
                    if p or c[f"sym{i}_fills"]:
                        row.append(f"{text(c[f'sym{i}_name'])} {p:+d} PnL {pnl:+,.2f}")
                for k in range(0, len(row), 4):
                    out.append(("", "  " + "   ".join(row[k:k + 4])))
                rj = {r: c.get(f"risk_{r}", 0) for r in RISK[1:]}
                top = ", ".join(f"{k} {v}" for k, v in sorted(rj.items(), key=lambda x: -x[1])[:4] if v)
                out.append(("", f"  total PnL ${s64(c['pnl_units']) / 10000:+,.2f}   orders {c['orders_sent']:,} fills {c['fills']:,}"
                                f" open {c['open_orders']}   rejects: {top or 'none'}"))
                kill = c["kill"]
                ks = f"TRIPPED ({KILL[c['kill_reason']] if c['kill_reason'] < len(KILL) else '?'})" if kill else "armed"
                kd = f" all cancelled in {c['kill_done_ms']} ms" if kill and c["kill_done_ms"] else ""
                out.append(("bad" if kill else "good", f"  KILL SWITCH: {ks}{kd}    QUOTES: {'pulled' if c['pulled'] else 'on'} (pulls {c['pulls']})"
                                                       f"    crossed {c['crossed']}  unknown_refs {c['unknown_refs']}  illegal {c['illegal_transitions']}"
                                                       f"  hot_allocs {c['hot_allocs'] if c['alloc_check'] else 'n/a'}"))
            else:
                out.append(("warn", f" client {name}: no stats"))
        out.append(("dim", " keys: q quit | s next symbol | c next client "))
        return out

    def run(self, scr):
        curses.curs_set(0)
        scr.nodelay(True)
        curses.start_color()
        curses.use_default_colors()
        curses.init_pair(1, curses.COLOR_GREEN, -1)
        curses.init_pair(2, curses.COLOR_YELLOW, -1)
        curses.init_pair(3, curses.COLOR_RED, -1)
        curses.init_pair(4, curses.COLOR_CYAN, -1)
        styles = {"good": curses.color_pair(1), "warn": curses.color_pair(2), "bad": curses.color_pair(3) | curses.A_BOLD,
                  "title": curses.color_pair(4), "dim": curses.A_DIM, "": 0}
        while True:
            ch = scr.getch()
            if ch in (ord("q"), 27):
                return
            if ch == ord("s"):
                self.sel_sym += 1
            if ch == ord("c"):
                self.sel_client += 1
            h, w = scr.getmaxyx()
            scr.erase()
            for y, (st, line) in enumerate(self.lines(w - 1)[: h - 1]):
                try:
                    scr.addstr(y, 0, line[: w - 1], styles.get(st, 0))
                except curses.error:
                    pass
            scr.refresh()
            time.sleep(0.25)


def main():
    clients = ["A", "B"]
    if "--clients" in sys.argv:
        clients = sys.argv[sys.argv.index("--clients") + 1].split(",")
    d = Dash(clients)
    if "--once" in sys.argv:  # plain-text snapshot (for scripts / recordings)
        d.lines(110)
        time.sleep(0.5)
        for _, line in d.lines(110):
            print(line)
        return
    curses.wrapper(d.run)


if __name__ == "__main__":
    main()
